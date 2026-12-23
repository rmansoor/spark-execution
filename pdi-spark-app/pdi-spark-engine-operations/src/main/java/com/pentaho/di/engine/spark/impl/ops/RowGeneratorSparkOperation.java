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
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.commons.lang3.StringUtils;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.CheckResultInterface;
import org.pentaho.di.core.Const;
import org.pentaho.di.core.RowMetaAndData;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.rowgenerator.RowGenerator;
import org.pentaho.di.trans.steps.rowgenerator.RowGeneratorMeta;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * "Generate rows" as a Spark range: the constant row is built once on the driver and repeated across partitions, so
 * the rows are never held in driver memory. A step that never ends or adds time fields runs as a generic step.
 */
@SparkOperationMapping( stepIds = { "RowGenerator" } )
public class RowGeneratorSparkOperation extends BaseSparkOperation {
  static final String STEP_ID = "RowGenerator";
  private static final String ROW_NUMBER_COLUMN = "__pdi_row_generator_n__";

  private final transient TransMeta transMeta;
  private final transient StepMeta stepMeta;
  private final transient RowGeneratorMeta meta;
  private final transient JavaSparkContext sparkContext;

  public RowGeneratorSparkOperation( Operation operation, @SuppressWarnings( "unused" ) Transformation transformation,
                                     StepMeta stepMeta, JavaSparkContext sparkContext,
                                     @SuppressWarnings( "unused" ) ExecutionContext executionContext ) {
    super( operation );
    this.stepMeta = stepMeta;
    this.transMeta = stepMeta.getParentTransMeta();
    this.meta = MetaHelper.getTypedStepMeta( stepMeta, RowGeneratorMeta.class );
    this.sparkContext = sparkContext;
  }

  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( RowGeneratorSparkOperation::new, FileInputConverterFunction::new )
      .supporting( RowGeneratorSparkOperation::isSupported );
  }

  static boolean isSupported( StepMeta stepMeta ) {
    if ( !( stepMeta.getStepMetaInterface() instanceof RowGeneratorMeta ) ) {
      return false;
    }
    RowGeneratorMeta meta = (RowGeneratorMeta) stepMeta.getStepMetaInterface();
    return !meta.isNeverEnding() && StringUtils.isBlank( meta.getRowTimeField() )
      && StringUtils.isBlank( meta.getLastTimeField() );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    try {
      subscriber.setDatasetOutput( CompletableFuture.completedFuture( generate( subscriber ) ) );
    } catch ( RuntimeException e ) {
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
      throw e;
    }
  }

  Dataset<Row> generate( Subscriber subscriber ) {
    long limit = Const.toLong( transMeta.environmentSubstitute( meta.getRowLimit() ), -1L );
    if ( limit < 0 ) {
      throw new SparkEngineException( "Generate rows " + stepMeta.getName() + ": invalid row limit " + meta.getRowLimit() );
    }
    RowMetaAndData row = buildRow();
    StructType readSchema = new StructTypeMapper( row.getRowMeta() ).schema();
    SparkSession spark = Util.getSparkSession();
    // the one constant row, with Spark types
    Dataset<Row> constant = spark.createDataset(
      Collections.singletonList( new KettleRow( row.getRowMeta(), row.getData(), true ) ), Encoders.row( readSchema ) );
    Dataset<Row> counter = spark.range( 0, limit, 1, Math.max( 1, sparkContext.defaultParallelism() ) )
      .toDF( ROW_NUMBER_COLUMN );
    Column[] columns = Arrays.stream( constant.columns() ).map( constant::col ).toArray( Column[]::new );
    Dataset<Row> repeated = counter.crossJoin( constant ).select( columns );
    subscriber.getMetricsAccumulator().setCountRowIn( false );
    return repeated.mapPartitions(
      new FileInputConverterFunction( operationUUID, stepMeta, subscriber.getMetricsAccumulator() )
        .asRegisteredFunction( STEP_ID ).toMapPartitionsFunction(),
      Encoders.row( new StructTypeMapper( MetaHelper.getRowMeta( stepMeta ) ).schema() ) );
  }

  private RowMetaAndData buildRow() {
    List<CheckResultInterface> remarks = new ArrayList<>();
    try {
      RowMetaAndData row = RowGenerator.buildRow( meta, remarks, stepMeta.getName() );
      for ( CheckResultInterface remark : remarks ) {
        if ( remark.getType() == CheckResultInterface.TYPE_RESULT_ERROR ) {
          throw new SparkEngineException( "Generate rows " + stepMeta.getName() + ": " + remark.getText() );
        }
      }
      return row;
    } catch ( KettlePluginException e ) {
      throw new SparkEngineException( "Generate rows " + stepMeta.getName() + ": " + e.getMessage(), e );
    }
  }

  @Override
  public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }
}
