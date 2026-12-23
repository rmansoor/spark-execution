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

package com.pentaho.di.engine.spark.api;

import com.google.common.annotations.VisibleForTesting;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.functions.ops.functions.WaitForeverFunction;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.streaming.Duration;
import org.apache.spark.streaming.api.java.JavaInputDStream;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.pentaho.di.core.CheckResultInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.ExecutionResult;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.api.reporting.Status;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.streaming.common.BaseStreamStepMeta;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

public abstract class BaseSparkStreamingOperation extends BaseSparkOperation {
  protected final transient JavaSparkContext sparkContext;
  protected final transient BaseStreamStepMeta consumerMeta;
  protected final transient TransMeta transMeta;
  protected transient Transformation transformation;
  protected transient Subscriber subscriber;
  protected transient JavaStreamingContext javaStreamingContext;
  protected transient FunctionLogger operationLogger = FunctionLogger.empty();
  protected transient FunctionLogger transLogger = FunctionLogger.empty();
  private transient SparkEngineContext executionContext;
  private transient Map<String, Transformation> subTransformations;

  /**
   * Default Constructor
   * <p>
   * Called by reflection in {@link SparkOperationFactory}
   */
  @SuppressWarnings( "unused" )
  protected BaseSparkStreamingOperation( Operation operation, Transformation transformation,
                                         StepMeta stepMeta, JavaSparkContext sparkContext,
                                         ExecutionContext executionContext ) {
    this( operation, stepMeta, sparkContext );
    this.executionContext = (SparkEngineContext) executionContext;
    this.transformation = transformation;
    this.subTransformations = (HashMap) transformation.getConfig( "SubTransformations" ).get();
  }

  public BaseSparkStreamingOperation( Operation operation, StepMeta stepMeta, JavaSparkContext sparkContext ) {
    super( operation );
    transMeta = stepMeta.getParentTransMeta();
    consumerMeta = MetaHelper.getTypedStepMeta( stepMeta, BaseStreamStepMeta.class );
    this.sparkContext = sparkContext;
  }

  /**
   * Create new Spark stream to be used for sub-transformation execution.
   *
   * @return Spark streaming object
   */
  protected abstract JavaInputDStream<JavaRDD> buildStream();

  /**
   * Covert {@link JavaRDD} records types to Kettle {@link Row} type.
   *
   * @param javaRDD RDD to conver record types
   * @return new Dataset with records in as {@link Row} type
   */
  protected abstract Dataset<Row> mapPartitions( JavaRDD javaRDD );

  @VisibleForTesting
  protected void executeStreamingTransformation() {
    try {
      checkMeta();
      Duration duration = new Duration(
        Long.parseLong( transMeta.environmentSubstitute( consumerMeta.getBatchDuration() ) ) );
      if ( null == javaStreamingContext ) {
        javaStreamingContext =
          new JavaStreamingContext( sparkContext, duration );
        executionContext.registerStreamingContext( javaStreamingContext );
      }

      final JavaInputDStream<?> stream = buildStream();

      stream.foreachRDD( rdd -> executeSubTransformation( rdd, stream ) );

      javaStreamingContext.start();
      javaStreamingContext.awaitTermination();
    } catch ( Throwable e ) {
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
    }
  }

  private void checkMeta() {
    List<CheckResultInterface> remarks = new ArrayList<>();
    RowMetaInterface rowMeta = MetaHelper.getRowMeta( transMeta, operation.getId() );
    StepMeta stepMeta = MetaHelper.getStepMeta( getId(), transMeta );
    consumerMeta
      .check( remarks, transMeta, stepMeta, rowMeta, new String[] {}, new String[] {}, rowMeta, transMeta, null, null );

    if ( !remarks.isEmpty() ) {
      String checkErrorMsg =
        remarks.stream().map( CheckResultInterface::getText ).collect( Collectors.joining( "\n" ) );
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), checkErrorMsg );
    }
  }

  protected void executeSubTransformation( JavaRDD javaRDD, JavaInputDStream<?> stream ) {
    String transformationPath = transMeta.environmentSubstitute( consumerMeta.getTransformationPath() );
    SparkEngineContext subTransContext = executionContext.createSubTransContext( transformationPath );

    subTransContext.setInitialDataset( mapPartitions( javaRDD ).cache() );
    subscriber.initializeContext( subTransContext, subTransContext.getTransformation() );

    try {
      ExecutionResult executionResult = subTransContext.execute().get();
      executionResult.getDataEventReport().entrySet().stream().map( e -> e.getValue().getDropped() )
        .filter( dropped -> dropped > 0 ).findFirst().ifPresent( dropped -> javaStreamingContext.stop() );
      postExecution( javaRDD, stream );
    } catch ( Exception e ) {
      subscriber.updateStatus( Status.FAILED, e.getMessage() );
      javaStreamingContext.stop();
    }
  }

  //could be implemented by sub-classes
  protected void postExecution( JavaRDD javaRDD, JavaInputDStream<?> stream ) {
  }

  @Override
  public void apply( Subscriber subscriber ) {
    this.subscriber = subscriber;

    // Create operation logger
    operationLogger = Util.getOperationLogger( subscriber );
    transLogger = Util.getTransformationLogger( subscriber );

    CompletableFuture.runAsync( this::executeStreamingTransformation, subscriber::registerDriverAction );
    Row row = new KettleRow( dummyStructType(), new Object[] { "value" } );
    JavaRDD<Row> rdd = sparkContext.parallelize( Collections.singletonList( row ) )
      .filter( new WaitForeverFunction().asRegisteredFunction( consumerMeta.getParentStepMeta().getStepID() ) );
    subscriber.setOutput( rdd );
  }

  private StructType dummyStructType() {
    List<StructField> fields = Arrays.asList( DataTypes.createStructField( "name", DataTypes.StringType, true ) );
    return DataTypes.createStructType( fields );
  }

  @Override
  public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  @VisibleForTesting
  public void setJavaStreamingContext( JavaStreamingContext javaStreamingContext ) {
    this.javaStreamingContext = javaStreamingContext;
  }

  @VisibleForTesting
  public void setSubscriber( Subscriber subscriber ) {
    this.subscriber = subscriber;
  }
}
