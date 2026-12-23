/*
 *  * ! CROSSWALK DATA PROPRIETARY AND CONFIDENTIAL
 *  *
 *  *  Copyright 2027 Crosswalk Data. All rights reserved.
 *  *
 *  *  NOTICE: All information including source code contained herein is, and
 *  *  remains the sole property of Crosswalk Data and its licensors. The intellectual
 *  *  and technical concepts contained herein are proprietary and confidential
 *  *  to, and are trade secrets of Crosswalk Data and may be covered by U.S. and foreign
 *  *  patents, or patents in process, and are protected by trade secret and
 *  *  copyright laws. The receipt or possession of this source code and/or related
 *  *  information does not convey or imply any rights to reproduce, disclose or
 *  *  distribute its contents, or to manufacture, use, or sell anything that it
 *  *  may describe, in whole or in part. Any reproduction, modification, distribution,
 *  *  or public display of this information without the express written authorization
 *  *  from Crosswalk Data is strictly prohibited and in violation of applicable laws and
 *  *  international treaties. Access to the source code contained herein is strictly
 *  *  prohibited to anyone except those individuals and entities who have executed
 *  *  confidentiality and non-disclosure agreements or other agreements with Crosswalk Data,
 *  *  explicitly covering such access.
 *  *
 *  */

package com.pentaho.di.engine.spark.impl.ops;

import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.functions.FileInputConverterFunction;
import com.pentaho.di.engine.spark.impl.ops.util.FileUtil;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.trans.step.StepMeta;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * Base of the lakehouse input operations: the subclass opens the source; this class applies the optional filter and
 * selects the step's fields, each read from its column and cast to its PDI type. A string column read into a Date or
 * Timestamp field with a format is parsed with that format. Spark pushes the column list and the filter down to the
 * scan.
 */
public abstract class LakehouseInputSparkOperation extends BaseSparkOperation {
  private static final LogChannelInterface LOG = new LogChannel( LakehouseInputSparkOperation.class );

  protected final transient StepMeta stepMeta;
  protected final transient JavaSparkContext sparkContext;

  protected LakehouseInputSparkOperation( Operation operation, StepMeta stepMeta, JavaSparkContext sparkContext ) {
    super( operation );
    this.stepMeta = stepMeta;
    this.sparkContext = sparkContext;
  }

  /** @return the step id the row function is registered under */
  protected abstract String stepId();

  /** @return the source rows with their own columns */
  protected abstract Dataset<Row> source( StepSettings settings );

  /**
   * @return columns for output fields after the field list (for example a file name field), in order; each is cast
   * to its field type
   */
  protected List<Column> extraColumns( StepSettings settings, Dataset<Row> source ) {
    return java.util.Collections.emptyList();
  }

  /** Last change to the selected rows (for example a row limit). */
  protected Dataset<Row> finish( StepSettings settings, Dataset<Row> selected ) {
    return selected;
  }

  @Override
  public void apply( Subscriber subscriber ) {
    try {
      subscriber.setDatasetOutput( CompletableFuture.completedFuture( read( subscriber ) ) );
    } catch ( RuntimeException e ) {
      LOG.logError( stepMeta.getName() + " failed: " + e.getMessage(), e );
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
      throw e;
    }
  }

  Dataset<Row> read( Subscriber subscriber ) {
    StepSettings s = new StepSettings( stepMeta );
    Dataset<Row> df = source( s );
    String filter = s.get( "filter" );
    if ( filter != null ) {
      df = df.where( filter );
    }
    StructType target = new StructTypeMapper( MetaHelper.getRowMeta( stepMeta ) ).schema();
    List<String> names = s.fieldValues( "name" );
    List<String> columns = s.fieldValues( "column" );
    List<String> formats = s.fieldValues( "format" );
    List<Column> extras = extraColumns( s, df );
    if ( names.size() + extras.size() != target.fields().length ) {
      throw s.error( "the field list does not match the step's output fields" );
    }
    StructType sourceSchema = df.schema();
    Column[] select = new Column[ target.fields().length ];
    for ( int i = 0; i < extras.size(); i++ ) {
      StructField f = target.fields()[ names.size() + i ];
      select[ names.size() + i ] = extras.get( i ).cast( f.dataType() ).as( f.name() );
    }
    for ( int i = 0; i < names.size(); i++ ) {
      StructField f = target.fields()[ i ];
      String column = columns.get( i ) != null ? columns.get( i ) : names.get( i );
      Column c = functions.col( quote( column ) );
      boolean fromString = Arrays.stream( sourceSchema.fields() )
        .anyMatch( sf -> sf.name().equalsIgnoreCase( column ) && sf.dataType().sameType( DataTypes.StringType ) );
      if ( fromString && f.dataType().sameType( DataTypes.TimestampType ) && formats.get( i ) != null ) {
        c = functions.to_timestamp( c, formats.get( i ) );
      } else {
        c = c.cast( f.dataType() );
      }
      select[ i ] = c.as( f.name() );
    }
    subscriber.getMetricsAccumulator().setCountRowIn( false );
    return finish( s, df.select( select ) ).mapPartitions(
      new FileInputConverterFunction( operationUUID, stepMeta, subscriber.getMetricsAccumulator() )
        .asRegisteredFunction( stepId() ).toMapPartitionsFunction(),
      Encoders.row( target ) );
  }

  /** A column name as one identifier, so names with dots or spaces work. */
  static String quote( String column ) {
    return "`" + column.replace( "`", "``" ) + "`";
  }

  protected String uri( String path ) {
    try {
      return FileUtil.translateUri( path, stepMeta.getParentTransMeta() );
    } catch ( FileSystemException e ) {
      throw new SparkEngineException( "Unable to translate " + path, e );
    }
  }

  @Override
  public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }
}
