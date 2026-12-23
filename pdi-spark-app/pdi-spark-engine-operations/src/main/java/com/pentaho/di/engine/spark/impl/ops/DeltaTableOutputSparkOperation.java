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
import com.pentaho.di.engine.spark.impl.events.FinalOperationEvent;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.functions.DummyRowFunction;
import com.pentaho.di.engine.spark.impl.ops.util.FileUtil;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import com.pentaho.di.engine.spark.util.Util;
import io.delta.tables.DeltaTable;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.DataFrameWriter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.step.StepMeta;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

/**
 * Delta Table Output on Spark: writes the incoming rows to a Delta table by name or path in one of three modes:
 * append, overwrite, or replace_where (overwrite only the rows matching a condition). When the table exists, each
 * field is cast to the type of the table column with the same name, because PDI has fewer types than Delta (an
 * Integer is always a long); Spark's ANSI casts fail on overflow instead of changing values. Fields the table does not
 * have are added only with "merge_schema".
 */
@SparkOperationMapping( stepIds = { DeltaTableOutputSparkOperation.STEP_ID } )
public class DeltaTableOutputSparkOperation extends BaseSparkOperation {
  static final String STEP_ID = "DeltaTableOutput";
  static final List<String> MODES = Arrays.asList( "append", "overwrite", "replace_where" );
  private static final LogChannelInterface LOG = new LogChannel( DeltaTableOutputSparkOperation.class );

  private final transient StepMeta stepMeta;
  private final transient JavaSparkContext sparkContext;
  private final boolean isFinalOperation;

  public DeltaTableOutputSparkOperation( Operation operation,
                                         @SuppressWarnings( "unused" ) Transformation transformation,
                                         StepMeta stepMeta, JavaSparkContext sparkContext,
                                         @SuppressWarnings( "unused" ) ExecutionContext executionContext ) {
    super( operation );
    this.stepMeta = stepMeta;
    this.sparkContext = sparkContext;
    this.isFinalOperation = operation.getHopsOut() == null || operation.getHopsOut().isEmpty();
  }

  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( DeltaTableOutputSparkOperation::new, DummyRowFunction::new );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    Dataset<Row> input = subscriber.getDatasetInput().orElseGet( this::emptyDataset );
    // the next steps get the rows unchanged; only the written rows are counted
    subscriber.getExpectedOutputs().forEach( output -> subscriber.addDatasetOutput( output, input ) );
    Dataset<Row> counted = input.mapPartitions(
      new DummyRowFunction( operationUUID, subscriber.getMetricsAccumulator() )
        .asRegisteredFunction( STEP_ID ).toMapPartitionsFunction(),
      Encoders.row( new StructTypeMapper( MetaHelper.getRowMeta( stepMeta ) ).schema() ) );
    subscriber.registerDriverAction( () -> {
      try {
        write( counted );
        if ( isFinalOperation ) {
          FinalOperationEvent.sendEvent( sparkContext, getUUID() );
        }
      } catch ( RuntimeException e ) {
        LOG.logError( "Delta Table Output " + stepMeta.getName() + " failed: " + e.getMessage(), e );
        OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
      }
    } );
  }

  void write( Dataset<Row> rows ) {
    StepSettings s = new StepSettings( stepMeta );
    String table = s.get( "table" );
    String path = s.get( "path" );
    if ( ( table == null ) == ( path == null ) ) {
      throw s.error( "set either a table name or a path" );
    }
    String mode = Optional.ofNullable( s.get( "mode" ) ).orElse( "append" ).toLowerCase( Locale.ROOT );
    if ( !MODES.contains( mode ) ) {
      throw s.error( "unknown write mode " + mode + "; use append, overwrite or replace_where" );
    }
    String location = path == null ? null : uri( path );
    SparkSession spark = Util.getSparkSession();
    StructType existing = existingSchema( spark, table, location );
    Dataset<Row> data = existing == null ? rows : castToTable( rows, existing );

    DataFrameWriter<Row> writer = data.write().format( "delta" )
      .mode( "append".equals( mode ) ? SaveMode.Append : SaveMode.Overwrite );
    if ( "replace_where".equals( mode ) ) {
      String condition = s.get( "condition" );
      if ( condition == null ) {
        throw s.error( "the replace_where mode needs a condition" );
      }
      writer.option( "replaceWhere", condition );
    }
    if ( s.isYes( "merge_schema" ) ) {
      writer.option( "mergeSchema", "true" );
    }
    List<String> partitions = s.list( "partition_columns" );
    if ( !partitions.isEmpty() ) {
      writer.partitionBy( partitions.toArray( new String[ 0 ] ) );
    }
    if ( table != null ) {
      writer.saveAsTable( table );
    } else {
      writer.save( location );
    }
  }

  /** @return the schema of the existing table, or null when there is no table yet */
  static StructType existingSchema( SparkSession spark, String table, String location ) {
    if ( table != null ) {
      return spark.catalog().tableExists( table ) ? spark.table( table ).schema() : null;
    }
    return DeltaTable.isDeltaTable( spark, location ) ? DeltaTable.forPath( spark, location ).toDF().schema() : null;
  }

  /** Casts each field to the type of the table column with the same name (case-insensitive, as Delta matches). */
  static Dataset<Row> castToTable( Dataset<Row> rows, StructType table ) {
    Column[] columns = Arrays.stream( rows.schema().fields() ).map( f -> {
      Column c = functions.col( DeltaTableInputSparkOperation.quote( f.name() ) );
      Optional<StructField> target = Arrays.stream( table.fields() )
        .filter( t -> t.name().equalsIgnoreCase( f.name() ) ).findFirst();
      return target.isPresent() && !target.get().dataType().sameType( f.dataType() )
        ? c.cast( target.get().dataType() ).as( f.name() ) : c;
    } ).toArray( Column[]::new );
    return rows.select( columns );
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
