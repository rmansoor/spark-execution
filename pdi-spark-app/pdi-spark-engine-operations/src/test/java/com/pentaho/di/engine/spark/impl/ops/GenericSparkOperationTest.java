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
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.SparkSession;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.exception.KettleStepException;
import org.pentaho.di.core.util.AbstractStepMeta;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.engine.model.Transformation;
import org.pentaho.di.trans.Trans;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepDataInterface;
import org.pentaho.di.trans.step.StepInterface;
import org.pentaho.di.trans.step.StepMeta;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class ) public class GenericSparkOperationTest extends BaseSparkTest {
  @Mock SparkConf sparkConfig;
  private Operation operation;
  private StepMeta stepMeta;
  private GenericSparkOperation outputSparkOperation;
  private Dataset inputDataset;
  @Mock private Subscriber subscriber;
  @Mock private MetricsAccumulator metricsAccumulator;

  @Before public void setup() throws KettleStepException {
    String stepName = "StepName";
    stepMeta = new StepMeta( stepName, new AbstractStepMeta() {
      @Override
      public void setDefault() {
      }

      @Override
      public StepInterface getStep( StepMeta stepMeta, StepDataInterface stepDataInterface, int copyNr,
                                    TransMeta transMeta, Trans trans ) {
        return null;
      }
    } );

    TransMeta transMeta = new TransMeta();
    transMeta.addStep( stepMeta );

    Transformation transformation = new Transformation( "transformationId" );
    operation = new Operation( stepName, transformation );
    SparkSession spark = SparkSession.builder().config( javaSparkContext.getConf() ).getOrCreate();

    inputDataset = spy( spark.createDataset( javaSparkContext.parallelize( ImmutableList.of( "a", "b" ) ).rdd(),
      Encoders.javaSerialization( String.class ) ) );

    when( subscriber.getDatasetInput() ).thenReturn( Optional.of( inputDataset ) );

    outputSparkOperation = new GenericSparkOperation( javaSparkContext, operation, stepMeta, true );
    when( subscriber.getMetricsAccumulator() ).thenReturn( metricsAccumulator );
  }

  @SuppressWarnings( "unchecked" )
  @Test public void testApplyParallelSafe() {
    GenericSparkOperation op = new GenericSparkOperation( javaSparkContext, operation, stepMeta, true );
    op.apply( subscriber );
    verify( inputDataset, never() ).coalesce( anyInt() );
    verify( subscriber, times( 1 ) ).setDatasetOutput( any( CompletableFuture.class ) );
  }

  @SuppressWarnings( "unchecked" )
  @Test public void testApplyNotParallelSafe() {
    GenericSparkOperation op = new GenericSparkOperation( javaSparkContext, operation, stepMeta, false );
    op.apply( subscriber );
    verify( inputDataset ).coalesce( 1 );
    verify( subscriber, times( 1 ) ).setDatasetOutput( any( CompletableFuture.class ) );
  }

  @Test public void testApplyNoInput() {
    when( subscriber.getDatasetInput() ).thenReturn( Optional.empty() );
    GenericSparkOperation op = new GenericSparkOperation( javaSparkContext, operation, stepMeta, false );
    op.apply( subscriber );
    verify( inputDataset, never() ).coalesce( 1 );
    verify( subscriber, times( 1 ) ).setDatasetOutput( any( CompletableFuture.class ) );
  }

  @Test public void testForceCoalesceOverrideWithDaemonConfigOnAndStepTuningOn() {
    forceCoalesceTestHelper( true, true );
    verify( inputDataset, never() ).coalesce( 1 ); // does not call force-coalesce, uses step tuning
  }

  @Test public void testForceCoalesceOverrideWithDaemonConfigOffAndStepTuningOff() {
    forceCoalesceTestHelper( true, false );
    verify( inputDataset ).coalesce( 1 ); // uses force-coalesce
  }

  @Test public void testForceCoalesceOverrideWithDaemonConfigOffAndStepOn() {
    forceCoalesceTestHelper( false, true );
    verify( inputDataset ).coalesce( 1 ); // uses force-coalesce
  }

  @Test public void testForceCoalesceOverrideWithDaemonConfigOffAndStepOff() {
    forceCoalesceTestHelper( false, false );
    verify( inputDataset ).coalesce( 1 ); // uses force-coalesce
  }


  private void forceCoalesceTestHelper( boolean daemonOverrideConfigActive, boolean stepTuningActive ) {
    // simulate application.properties with stepTuningOverrideForceCoalesceList=true
    JavaSparkContext customContext = spy( javaSparkContext );
    when( sparkConfig.getenv( "STEP_TUNING_OVERRIDE_FORCE_COALESCE_LIST" ) ).thenReturn(
      daemonOverrideConfigActive ? "true" : "false" );
    when( customContext.getConf() ).thenReturn( sparkConfig );

    // create a non-parallel generic operation
    GenericSparkOperation op = new GenericSparkOperation( customContext, operation, stepMeta, false );

    // simulate step-level tuning available (e.g., repartition.numPartitions=4)
    if ( stepTuningActive ) {
      op.setNumPartitions( 4 ); // simulate step applying tuning, setting repartition.numPartitions=4
    }
    op.apply( subscriber );
  }


}
