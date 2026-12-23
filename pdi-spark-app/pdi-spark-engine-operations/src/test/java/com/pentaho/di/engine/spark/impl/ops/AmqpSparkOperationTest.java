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

import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseStreamingOperationTest;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.receivers.AmqpSparkReceiver;
import com.pentaho.di.trans.steps.amqp.AmqpConsumerMeta;
import com.pentaho.di.trans.steps.amqp.AmqpMeta;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.rdd.RDD;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoder;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.plugins.PluginRegistry;
import org.pentaho.di.core.plugins.StepPluginType;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import scala.Tuple4;

import java.util.Collections;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.validateMockitoUsage;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;


@RunWith( MockitoJUnitRunner.class )
public class AmqpSparkOperationTest extends BaseStreamingOperationTest {
  public static final String OPERATION_ID = "operationId";

  AmqpSparkOperation amqpSparkOperation;
  AmqpConsumerMeta amqpConsumerMeta;
  AmqpMeta amqpMeta;

  @Mock JavaRDD<Tuple4> javaRDD;
  private TransMeta transMeta;
  @Mock private JavaStreamingContext javaStreamingContext;
  private StepMeta stepMeta;
  private MockedStatic<SparkSession> sparkSessionMockedStatic;
  @Mock private SparkSession sparkSession;
  @Mock private SparkSession.Builder sparkSessionBuilder;
  @Mock protected Dataset<Row> dataset;

  @BeforeClass
  public static void setUpBeforeClass() throws Exception {
    KettleEnvironment.init();
    PluginRegistry.init( true );
    StepPluginType.getInstance().handlePluginAnnotation(
      AmqpConsumerMeta.class,
      AmqpConsumerMeta.class.getAnnotation( org.pentaho.di.core.annotations.Step.class ),
      Collections.emptyList(), false, null );
  }

  @Before
  public void setup() {
    super.setup();
    MockitoAnnotations.initMocks( this );

    amqpMeta = new AmqpMeta();

    amqpMeta.connection = "amqp://Encom.com";
    amqpMeta.exchangeType = "DIRECT";
    amqpMeta.directExchange = "Stock";
    amqpMeta.username = "Alan1";
    amqpMeta.password = "Tron";
    amqpMeta.headerKeys.add( "headerOne" );
    amqpMeta.headerKeys.add( "headerTwo" );
    amqpMeta.headerValues.add( "valOne" );
    amqpMeta.headerValues.add( "valTwo" );

    amqpConsumerMeta = new AmqpConsumerMeta( amqpMeta );
    amqpConsumerMeta.setDefault();
    amqpConsumerMeta.directQueue = "Q*bert";
    amqpConsumerMeta.directRoutingKeys.add( "OneKey" );
    amqpConsumerMeta.directRoutingKeys.add( "TwoKey" );
    amqpConsumerMeta.matchAnyHeader = false;

    stepMeta = new StepMeta( "Amqp Consumer Input Step", amqpConsumerMeta );
    transMeta = new TransMeta();
    stepMeta.setParentTransMeta( transMeta );

    sparkSessionMockedStatic = Mockito.mockStatic( SparkSession.class );
    sparkSessionMockedStatic.when( SparkSession::builder ).thenReturn( sparkSessionBuilder );
    when( sparkSessionBuilder.getOrCreate() ).thenReturn( sparkSession );
  }

  @After
  public void cleanup() {
    validateMockitoUsage();
    sparkSessionMockedStatic.close();
  }

  private void initAmqpSparkOp() {
    amqpSparkOperation = new AmqpSparkOperation( new Operation( OPERATION_ID, transformation ),
      transformation, stepMeta, mock( JavaSparkContext.class ), mock( SparkEngineContext.class ) );
    amqpSparkOperation.setJavaStreamingContext( javaStreamingContext );
    amqpSparkOperation = spy( amqpSparkOperation );
  }

  @Test
  public void testBuildStream() {
    AmqpSparkReceiver receiver = mock( AmqpSparkReceiver.class );
    initAmqpSparkOp();
    doReturn( receiver ).when( amqpSparkOperation )
      .createReceiver( anyMap(), anyMap(), anyBoolean(), anyString(), anyInt() );
    amqpSparkOperation.buildStream();
    verify( amqpSparkOperation ).createReceiver( eq( amqpConsumerMeta.toParamMap() ),
      eq( amqpConsumerMeta.getHeaders() ), eq( amqpConsumerMeta.matchAnyHeader ), anyString(), anyInt() );
  }

  @Test
  public void testBuildStreamSubsVariables() {
    transMeta.setVariable( "user", "kingRoland" );
    transMeta.setVariable( "password", "12345" );

    amqpMeta.username = "${user}";
    amqpMeta.password = "${password}";

    AmqpConsumerMeta subbedMeta = (AmqpConsumerMeta) amqpConsumerMeta.withVariables( transMeta );

    AmqpSparkReceiver receiver = mock( AmqpSparkReceiver.class );
    initAmqpSparkOp();
    doReturn( receiver ).when( amqpSparkOperation )
      .createReceiver( anyMap(), anyMap(), anyBoolean(), anyString(), anyInt() );
    amqpSparkOperation.buildStream();

    verify( amqpSparkOperation ).createReceiver( eq( subbedMeta.toParamMap() ),
      eq( subbedMeta.getHeaders() ), eq( subbedMeta.matchAnyHeader ), anyString(), anyInt() );
    Assert.assertEquals( "Variables should be substituted on init", "kingRoland",
      amqpSparkOperation.amqpConsumerMeta.amqpMeta.username );
    Assert.assertEquals( "12345", amqpSparkOperation.amqpConsumerMeta.amqpMeta.password );
  }

  @Test
  public void testMapPartitions() {
    initAmqpSparkOp();
    doReturn( dataset ).when( sparkSession ).createDataset( any( RDD.class ), any( Encoder.class ) );
    RDD mockRdd = mock( RDD.class );
    doReturn( mockRdd ).when( javaRDD ).rdd();

    MetricsAccumulator mockAccumulator = mock( MetricsAccumulator.class );
    Subscriber mockSubscriber = mock( Subscriber.class );
    doReturn( mockAccumulator ).when( mockSubscriber ).getMetricsAccumulator();
    amqpSparkOperation.setSubscriber( mockSubscriber );
    amqpSparkOperation.mapPartitions( javaRDD );
    verify( sparkSession ).createDataset( eq( mockRdd ), any( Encoder.class ) );
    ArgumentCaptor<RowMeta> rowMetaArgumentCaptor = ArgumentCaptor.forClass( RowMeta.class );
    verify( amqpSparkOperation ).getMapFunction( rowMetaArgumentCaptor.capture(), any( MetricsAccumulator.class ) );
    Assert.assertArrayEquals( rowMetaArgumentCaptor.getValue().getFieldNamesAndTypes( 8 ),
      amqpConsumerMeta.getRowMeta( null, null ).getFieldNamesAndTypes( 8 ) );
    verify( dataset ).mapPartitions( any( MapPartitionsFunction.class ), any( Encoder.class ) );
  }
}
