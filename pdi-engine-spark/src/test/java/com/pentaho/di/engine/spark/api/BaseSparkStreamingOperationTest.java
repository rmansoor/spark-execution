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

import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.test.PdiSparkEngineTestUtil;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.VoidFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.streaming.api.java.JavaInputDStream;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.CheckResult;
import org.pentaho.di.core.CheckResultInterface;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.variables.VariableSpace;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.engine.model.Transformation;
import org.pentaho.di.repository.Repository;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.step.mqtt.MQTTConsumerMeta;
import org.pentaho.metastore.api.IMetaStore;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;

import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.validateMockitoUsage;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class BaseSparkStreamingOperationTest {
  String subTransformationPath = "subtranslocation.ktr";
  @Mock Dataset dataset;
  @Mock JavaRDD javaRDD;
  @Mock JavaStreamingContext javaStreamingContext;
  @Mock Subscriber subscriber;
  @Mock SparkEngineContext subTransContext;
  private DummyStreamingOperation dummyOperationSpy;
  private MQTTConsumerMeta consumerInputMetaSpy;
  private TransMeta transMetaSpy;
  private Transformation subtransformation;
  private StepMeta stepMeta;
  private List<CheckResultInterface> testRemarks = new ArrayList<>();

  SparkSession sparkSession;
  JavaSparkContext javaSparkContext;

  @Before
  public void setup() {
    try {
      KettleEnvironment.init();
    } catch ( KettleException e ) {
      throw new RuntimeException( "Unable to init KettleEnvironment in BaseStreamingSparkOperationTest.", e );
    }

    MockitoAnnotations.initMocks( this );
    JavaInputDStream javaInputDStream = mock( JavaInputDStream.class );
    doAnswer( invocation -> {
      VoidFunction function = (VoidFunction) invocation.getArguments()[ 0 ];
      function.call( javaRDD );
      return null;
    } ).when( javaInputDStream ).foreachRDD( any( VoidFunction.class ) );

    consumerInputMetaSpy = spy( new MQTTConsumerMeta() {
      @Override
      public void check( List<CheckResultInterface> remarks, TransMeta transMeta, StepMeta stepMeta,
                         RowMetaInterface prev,
                         String[] input, String[] output, RowMetaInterface info, VariableSpace space,
                         Repository repository,
                         IMetaStore metaStore ) {
        remarks.addAll( testRemarks );
      }
    } );
    consumerInputMetaSpy.setBatchDuration( "20000" );
    consumerInputMetaSpy.setBatchSize( "0" );
    consumerInputMetaSpy.setTransformationPath( subTransformationPath );

    stepMeta = new StepMeta( "Kafka Consumer Input Step", consumerInputMetaSpy );

    transMetaSpy = spy( new TransMeta() );
    stepMeta.setParentTransMeta( transMetaSpy );
    when( transMetaSpy.getSteps() ).thenReturn( Collections.singletonList( stepMeta ) );

    Transformation transformation = new Transformation( "transformationId" );
    HashMap<String, org.pentaho.di.engine.model.Transformation> transformationConfig = new HashMap<>();
    subtransformation = new org.pentaho.di.engine.model.Transformation( "subtransformation" );
    transformationConfig.put( subTransformationPath, subtransformation );
    transformation.setConfig( "SubTransformations", transformationConfig );

    sparkSession = PdiSparkEngineTestUtil.configureWithDefaults( SparkSession.builder() )
      .appName( this.getClass().getSimpleName() )
      .getOrCreate();

    javaSparkContext = new JavaSparkContext( sparkSession.sparkContext() );

    SparkEngineContext executionContext = mock( SparkEngineContext.class );
    when( executionContext.createSubTransContext( subTransformationPath ) ).thenReturn( subTransContext );
    when( subTransContext.getTransformation() ).thenReturn( subtransformation );

    dummyOperationSpy = spy( new DummyStreamingOperation( new Operation( "Kafka Consumer Input Step", transformation ),
      transformation, stepMeta, javaSparkContext, executionContext, javaInputDStream ) );
    dummyOperationSpy.setJavaStreamingContext( javaStreamingContext );
    dummyOperationSpy.setSubscriber( subscriber );
  }

  @After
  public void validate() throws Exception {
    PdiSparkEngineTestUtil.close( sparkSession, javaSparkContext );
    sparkSession = null;
    javaSparkContext = null;
    validateMockitoUsage();
  }

  @Test
  public void testExecutingStreamingTransformation() {
    assertNull( dummyOperationSpy.operationLogger.getAccumulator() );

    dummyOperationSpy.executeStreamingTransformation();

    verify( consumerInputMetaSpy ).getBatchDuration();
    verify( dummyOperationSpy ).buildStream();
    verify( javaStreamingContext ).start();
    verify( dummyOperationSpy ).mapPartitions( javaRDD );
    verify( dataset ).cache();

    verify( transMetaSpy ).environmentSubstitute( subTransformationPath );
    verify( subTransContext ).setInitialDataset( null );
    verify( subscriber ).initializeContext( subTransContext, subtransformation );
    verify( subTransContext ).execute();

    verify( javaStreamingContext ).stop();
  }

  @Test
  public void testRunsCheckOnStepMeta() throws Exception {
    assertNull( dummyOperationSpy.operationLogger.getAccumulator() );
    String msg = "no, no no, nothing happens!";
    testRemarks.add( new CheckResult( 1, msg, stepMeta ) );
    RuntimeException expected = new RuntimeException( msg );


    try ( MockedStatic<OperationErrorEvent> operationErrorEventMockedStatic = Mockito.mockStatic(
      OperationErrorEvent.class ) ) {
      operationErrorEventMockedStatic.when( () -> OperationErrorEvent.sendEvent(
        any( JavaSparkContext.class ), any( String.class ), eq( expected ) ) ).thenThrow( expected );

      dummyOperationSpy.executeStreamingTransformation();

      operationErrorEventMockedStatic.verify( () -> OperationErrorEvent.sendEvent(
        any( JavaSparkContext.class ), any( String.class ), eq( expected.getMessage() ) ) );
    }
  }

  private class DummyStreamingOperation extends BaseSparkStreamingOperation {
    JavaInputDStream dStream;

    public DummyStreamingOperation( Operation operation,
                                    Transformation transformation,
                                    StepMeta stepMeta,
                                    JavaSparkContext sparkContext,
                                    ExecutionContext executionContext,
                                    JavaInputDStream dStream ) {
      this( operation, transformation, stepMeta, sparkContext, executionContext );
      this.dStream = dStream;
    }

    protected DummyStreamingOperation( Operation operation,
                                       Transformation transformation,
                                       StepMeta stepMeta,
                                       JavaSparkContext sparkContext,
                                       ExecutionContext executionContext ) {
      super( operation, transformation, stepMeta, sparkContext, executionContext );
    }

    @Override protected JavaInputDStream<JavaRDD> buildStream() {
      return dStream;
    }

    @Override protected Dataset<Row> mapPartitions( JavaRDD javaRDD ) {
      return dataset;
    }
  }
}
