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


import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.CustomCollectionAccumulator;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.logger.OperationLogger;
import com.pentaho.di.engine.spark.impl.test.PdiSparkEngineOpsTestUtil;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.exception.KettleStepException;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepInterface;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.abort.AbortMeta;

import java.io.IOException;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static com.pentaho.di.engine.spark.impl.SparkEngineContext.OP_LOGGING_ACCUM;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.pentaho.di.engine.api.reporting.Status.FAILED;
import static org.pentaho.di.engine.api.reporting.Status.FINISHED;

@RunWith( MockitoJUnitRunner.class )
public class AbortSparkOperationTest {
  @Mock Dataset<Row> kettleDataset;
  @Mock Subscriber subscriber;
  @Mock SparkEngineContext sparkEngineContext;
  @Mock MetricsAccumulator metricsAccumulator;
  @Mock StepInterface step;
  @Mock Operation operation;
  @Mock OperationLogger opLogger;
  @Mock Transformation trans;
  @Mock Row row1, row2;
  @Mock CustomCollectionAccumulator loggingAccum;
  @Mock TransMeta transMeta;
  @Mock RowMetaInterface rowMeta;

  AbortMeta smiMock = new AbortMeta();

  @Captor ArgumentCaptor<CompletableFuture<Dataset<Row>>> futureCaptor;

  StepMeta stepMeta = new StepMeta();

  AbortSparkOperation abortOp;
  SparkSession sparkSession;
  JavaSparkContext javaSparkContext;

  @Before
  public void before() throws KettleStepException {
    when( subscriber.getDatasetInput() ).thenReturn( Optional.of( kettleDataset ) );
    when( subscriber.getLogger() ).thenReturn( opLogger );
    when( subscriber.getMetricsAccumulator() ).thenReturn( metricsAccumulator );
    when( subscriber.getAccumulators() ).thenReturn( ImmutableMap.of( OP_LOGGING_ACCUM, loggingAccum ) );
    when( kettleDataset.map( (MapFunction<Row, Row>) any(), any() ) ).thenReturn(
      kettleDataset ); // just map back to the same mock
    doAnswer( invocation -> {
      ( (Runnable) invocation.getArguments()[ 0 ] ).run();
      return null;
    } ).when( subscriber ).registerDriverAction( any() );
    stepMeta.setParentTransMeta( transMeta );
    when( transMeta.getStepFields( (String) any() ) ).thenReturn( rowMeta );
    when( rowMeta.size() ).thenReturn( 0 );

    sparkSession = PdiSparkEngineOpsTestUtil.configureWithDefaults( SparkSession.builder() )
      .appName( this.getClass().getSimpleName() )
      .getOrCreate();
  }

  @After
  public void after() throws IOException {
    PdiSparkEngineOpsTestUtil.close( sparkSession, null );
    sparkSession = null;
    javaSparkContext = null;
  }

  @Test
  public void testAbortWithError() throws ExecutionException, InterruptedException {
    smiMock.setAbortOption( AbortMeta.AbortOption.ABORT_WITH_ERROR );

    stepMeta.setStepMetaInterface( smiMock );
    smiMock.setMessage( "abort message" );

    smiMock.setRowThreshold( "1" );
    smiMock.setAlwaysLogRows( true );
    abortOp = new AbortSparkOperation( operation, null, stepMeta, javaSparkContext, sparkEngineContext );

    when( kettleDataset.takeAsList( 2 ) ).thenReturn( ImmutableList.of( row1, row2 ) );

    abortOp.apply( subscriber );
    verify( subscriber ).setDatasetOutput( futureCaptor.capture() );
    futureCaptor.getValue().get();

    verify( opLogger ).error( contains( "abort message" ) );
    verify( metricsAccumulator ).addRowError();
    verify( subscriber ).updateStatus( FAILED, "abort message" );
  }

  @Test
  public void testAbortThresholdZeroAbortsOnFirstRow() throws ExecutionException, InterruptedException {
    // rows *up to* the threshold are allowed.  Any rows above should trigger.
    smiMock.setAbortOption( AbortMeta.AbortOption.SAFE_STOP );

    stepMeta.setStepMetaInterface( smiMock );
    smiMock.setMessage( "abort message" );

    smiMock.setRowThreshold( "0" );
    smiMock.setAlwaysLogRows( true );
    abortOp = new AbortSparkOperation( operation, null, stepMeta, javaSparkContext, sparkEngineContext );

    when( kettleDataset.takeAsList( 1 ) ).thenReturn( ImmutableList.of( row1, row2 ) );

    abortOp.apply( subscriber );
    verify( subscriber ).setDatasetOutput( futureCaptor.capture() );
    futureCaptor.getValue().get();

    verify( opLogger ).error( contains( "abort message" ) );
    verify( metricsAccumulator, never() ).addRowError();
    verify( subscriber, never() ).updateStatus( FAILED, "abort message" );
    verify( subscriber ).updateStatus( FINISHED, "abort message" );
    verify( sparkEngineContext ).stopTransformation();
  }


  @Test
  public void testAbortWithErrorFalse() throws ExecutionException, InterruptedException {
    smiMock.setAbortOption( AbortMeta.AbortOption.SAFE_STOP );

    stepMeta.setStepMetaInterface( smiMock );
    smiMock.setMessage( "abort message" );

    smiMock.setRowThreshold( "1" );
    smiMock.setAlwaysLogRows( true );
    abortOp = new AbortSparkOperation( operation, null, stepMeta, javaSparkContext, sparkEngineContext );

    when( kettleDataset.takeAsList( 2 ) ).thenReturn( ImmutableList.of( row1, row2 ) );

    abortOp.apply( subscriber );
    verify( subscriber ).setDatasetOutput( futureCaptor.capture() );
    futureCaptor.getValue().get();

    verify( opLogger ).error( contains( "abort message" ) );
    verify( metricsAccumulator, never() ).addRowError();
    verify( subscriber, never() ).updateStatus( FAILED, "abort message" );
    verify( subscriber ).updateStatus( FINISHED, "abort message" );
    verify( sparkEngineContext ).stopTransformation();
  }


  @Test
  public void whenAbortDoesNotReachThresholdThereShouldBeNoTransStop() throws ExecutionException,
    InterruptedException {
    smiMock.setAbortOption( AbortMeta.AbortOption.ABORT_WITH_ERROR );
    stepMeta.setStepMetaInterface( smiMock );
    smiMock.setMessage( "abort message" );

    smiMock.setRowThreshold( "4" );
    smiMock.setAlwaysLogRows( true );
    abortOp = new AbortSparkOperation( operation, null, stepMeta, javaSparkContext, sparkEngineContext );

    when( kettleDataset.takeAsList( 5 ) ).thenReturn( ImmutableList.of( row1, row2 ) );

    abortOp.apply( subscriber );
    verify( subscriber ).setDatasetOutput( futureCaptor.capture() );
    futureCaptor.getValue().get();

    verify( metricsAccumulator, never() ).addRowError();
    verify( subscriber, never() ).updateStatus( FAILED, "abort message" );
    verify( subscriber, never() ).updateStatus( FINISHED, "abort message" );
    verify( sparkEngineContext, never() ).stopTransformation();
  }

  @Test
  public void nullMessageAllowed() throws ExecutionException, InterruptedException {
    // https://jira.pentaho.com/browse/BACKLOG-22977
    smiMock.setAbortOption( AbortMeta.AbortOption.SAFE_STOP );
    stepMeta.setStepMetaInterface( smiMock );
    smiMock.setMessage( null );
    smiMock.setRowThreshold( "1" );
    smiMock.setAlwaysLogRows( true );
    abortOp = new AbortSparkOperation( operation, null, stepMeta, javaSparkContext, sparkEngineContext );

    when( kettleDataset.takeAsList( 2 ) ).thenReturn( ImmutableList.of( row1, row2 ) );
    abortOp.apply( subscriber );
    verify( subscriber ).setDatasetOutput( futureCaptor.capture() );
    futureCaptor.getValue().get();

    verify( opLogger ).error( Mockito.anyString() );
    verify( metricsAccumulator, never() ).addRowError();
    verify( subscriber, never() ).updateStatus( FAILED, "abort message" );
    verify( subscriber ).updateStatus( FINISHED, null );
    verify( sparkEngineContext ).stopTransformation();
  }
}
