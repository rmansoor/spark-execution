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

import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.functions.FileInputConverterFunction;
import com.pentaho.di.engine.spark.impl.ops.util.FileUtil;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.DataFrameReader;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.step.StepMeta;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * Delta Table Input on Spark: reads a Delta table by name or path, optionally at a version or timestamp, applies the
 * filter, and selects the step's fields cast to their PDI types. Spark pushes the column list and the filter down to
 * the Delta scan. Table names need a Delta-aware catalog (spark.sql.catalog.spark_catalog, built in on Databricks).
 */
@SparkOperationMapping( stepIds = { DeltaTableInputSparkOperation.STEP_ID } )
public class DeltaTableInputSparkOperation extends BaseSparkOperation {
  static final String STEP_ID = "DeltaTableInput";
  private static final LogChannelInterface LOG = new LogChannel( DeltaTableInputSparkOperation.class );

  private final transient StepMeta stepMeta;
  private final transient JavaSparkContext sparkContext;

  public DeltaTableInputSparkOperation( Operation operation, @SuppressWarnings( "unused" ) Transformation transformation,
                                        StepMeta stepMeta, JavaSparkContext sparkContext,
                                        @SuppressWarnings( "unused" ) ExecutionContext executionContext ) {
    super( operation );
    this.stepMeta = stepMeta;
    this.sparkContext = sparkContext;
  }

  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( DeltaTableInputSparkOperation::new, FileInputConverterFunction::new );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    try {
      subscriber.setDatasetOutput( CompletableFuture.completedFuture( read( subscriber ) ) );
    } catch ( RuntimeException e ) {
      LOG.logError( "Delta Table Input " + stepMeta.getName() + " failed: " + e.getMessage(), e );
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
      throw e;
    }
  }

  Dataset<Row> read( Subscriber subscriber ) {
    StepSettings s = new StepSettings( stepMeta );
    String table = s.get( "table" );
    String path = s.get( "path" );
    String version = s.get( "version" );
    String timestamp = s.get( "timestamp" );
    if ( ( table == null ) == ( path == null ) ) {
      throw s.error( "set either a table name or a path" );
    }
    if ( version != null && timestamp != null ) {
      throw s.error( "set either a version or a timestamp, not both" );
    }
    DataFrameReader reader = Util.getSparkSession().read().format( "delta" );
    if ( version != null ) {
      try {
        reader.option( "versionAsOf", Long.parseLong( version ) );
      } catch ( NumberFormatException e ) {
        throw s.error( "the version must be a whole number: " + version );
      }
    }
    if ( timestamp != null ) {
      reader.option( "timestampAsOf", timestamp );
    }
    Dataset<Row> df = table != null ? reader.table( table ) : reader.load( uri( path ) );
    String filter = s.get( "filter" );
    if ( filter != null ) {
      df = df.where( filter );
    }
    StructType target = new StructTypeMapper( MetaHelper.getRowMeta( stepMeta ) ).schema();
    List<String> columns = s.fieldValues( "column" );
    List<String> names = s.fieldValues( "name" );
    if ( names.size() != target.fields().length ) {
      throw s.error( "the field list does not match the step's output fields" );
    }
    Column[] select = new Column[ target.fields().length ];
    for ( int i = 0; i < select.length; i++ ) {
      StructField f = target.fields()[ i ];
      String column = columns.get( i ) != null ? columns.get( i ) : names.get( i );
      select[ i ] = functions.col( quote( column ) ).cast( f.dataType() ).as( f.name() );
    }
    subscriber.getMetricsAccumulator().setCountRowIn( false );
    return df.select( select ).mapPartitions(
      new FileInputConverterFunction( operationUUID, stepMeta, subscriber.getMetricsAccumulator() )
        .asRegisteredFunction( STEP_ID ).toMapPartitionsFunction(),
      Encoders.row( target ) );
  }

  /** A column name as one identifier, so names with dots or spaces work. */
  static String quote( String column ) {
    return "`" + column.replace( "`", "``" ) + "`";
  }

  private String uri( String path ) {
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
