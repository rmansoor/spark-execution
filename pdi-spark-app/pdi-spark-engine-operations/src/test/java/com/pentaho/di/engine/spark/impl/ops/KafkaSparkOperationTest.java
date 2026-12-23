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

import com.pentaho.di.engine.spark.impl.BaseStreamingOperationTest;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Row;
import org.apache.spark.streaming.api.java.JavaInputDStream;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.apache.spark.streaming.kafka010.ConsumerStrategy;
import org.apache.spark.streaming.kafka010.KafkaUtils;
import org.apache.spark.streaming.kafka010.LocationStrategy;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.big.data.impl.cluster.NamedClusterImpl;
import org.pentaho.big.data.kettle.plugins.kafka.KafkaConsumerField;
import org.pentaho.big.data.kettle.plugins.kafka.KafkaConsumerInputMeta;
import org.pentaho.di.core.attributes.metastore.EmbeddedMetaStore;
import org.pentaho.di.core.osgi.api.NamedClusterOsgi;
import org.pentaho.di.core.osgi.api.NamedClusterServiceOsgi;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import java.util.ArrayList;

import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class KafkaSparkOperationTest extends BaseStreamingOperationTest {
  String clusterName = "My CDH";
  KafkaSparkOperation kafkaSparkOperation;
  KafkaConsumerInputMeta consumerInputMetaSpy;
  TransMeta transMetaSpy;
  SparkConf sparkConfSpy;

  @Mock JavaRDD<Consumer<Object, Object>> javaRDD;
  @Mock JavaRDD<Row> kettleRdd;
  @Mock NamedClusterServiceOsgi namedClusterService;
  @Mock EmbeddedMetaStore embeddedMetaStore;
  @Mock JavaSparkContext javaSparkContext;
  MockedStatic<KafkaUtils> kafkaUtilsMockedStatic;
  AutoCloseable mocks;

  @Before
  public void setup() {
    super.setup();
    mocks = MockitoAnnotations.openMocks( this );

    JavaInputDStream javaInputDStream = mock( JavaInputDStream.class );

    kafkaUtilsMockedStatic = Mockito.mockStatic( KafkaUtils.class );
    kafkaUtilsMockedStatic.when( () -> KafkaUtils.createDirectStream(
      any( JavaStreamingContext.class ), any( LocationStrategy.class ), any( ConsumerStrategy.class ) ) ).thenReturn(
      javaInputDStream );

    consumerInputMetaSpy = spy( KafkaConsumerInputMeta.class );
    consumerInputMetaSpy.setKeyField( new KafkaConsumerField( KafkaConsumerField.Name.KEY, "Key",
      KafkaConsumerField.Type.String ) );
    consumerInputMetaSpy.setMessageField( new KafkaConsumerField( KafkaConsumerField.Name.MESSAGE, "Message",
      KafkaConsumerField.Type.String ) );
    consumerInputMetaSpy.setConnectionType( KafkaConsumerInputMeta.ConnectionType.CLUSTER );
    consumerInputMetaSpy.setBatchDuration( "20000" );
    consumerInputMetaSpy.setBatchSize( "0" );
    consumerInputMetaSpy.setTransformationPath( transformationPath );
    consumerInputMetaSpy.setClusterName( clusterName );


    String topic = "cpu-temp-sensors";
    ArrayList<String> topics = new ArrayList<String>();
    topics.add( topic );
    consumerInputMetaSpy.setTopics( topics );

    sparkConfSpy = spy( new SparkConf() );
    SparkContext sparkContext = mock( SparkContext.class );
    when( sparkContext.conf() ).thenReturn( sparkConfSpy );
    when( javaSparkContext.sc() ).thenReturn( sparkContext );

    StepMeta stepMeta = new StepMeta( "Kafka Consumer Input Step", consumerInputMetaSpy );

    NamedClusterOsgi namedCluster = new NamedClusterImpl();
    namedCluster.setKafkaBootstrapServers( "127.0.0.1:32781" );

    when( namedClusterService.getNamedClusterByName( clusterName, embeddedMetaStore ) ).thenReturn( namedCluster );

    transMetaSpy = spy( new TransMeta() );
    transMetaSpy.setNamedClusterServiceOsgi( namedClusterService );
    when( transMetaSpy.getEmbeddedMetaStore() ).thenReturn( embeddedMetaStore );
    stepMeta.setParentTransMeta( transMetaSpy );

    kafkaSparkOperation =
      new KafkaSparkOperation( new Operation( "operationId", transformation ), transformation, stepMeta,
        javaSparkContext, mock( SparkEngineContext.class ) );
  }

  @After
  public void cleanup() {
    kafkaUtilsMockedStatic.close();
    try {
      mocks.close();
    } catch ( Exception e ) {
      fail( e.getMessage() );
    }
  }

  @SuppressWarnings( "ResultOfMethodCallIgnored" ) @Test
  public void testBuildStream() {
    String batchSize = "10";
    String partitionRate = "1234";
    consumerInputMetaSpy.setBatchSize( batchSize );
    consumerInputMetaSpy.getConfig().put( "spark.streaming.kafka.maxRatePerPartition", partitionRate );
    consumerInputMetaSpy.getConfig().put( "notspark", "something" );
    reset( consumerInputMetaSpy );

    kafkaSparkOperation.buildStream();
    verify( javaSparkContext ).sc();
    verify( consumerInputMetaSpy, atLeastOnce() ).getConfig();
    verify( sparkConfSpy ).set( "spark.streaming.kafka.maxRatePerPartition", partitionRate );
    verify( sparkConfSpy, never() ).set( "notspark", "something" );
    verify( consumerInputMetaSpy ).getConnectionType();
    verify( transMetaSpy ).getNamedClusterServiceOsgi();
    verify( namedClusterService ).getNamedClusterByName( clusterName, embeddedMetaStore );
    verify( consumerInputMetaSpy ).getKeyField();
    verify( consumerInputMetaSpy ).getMessageField();
    verify( consumerInputMetaSpy ).getConsumerGroup();
    verify( consumerInputMetaSpy ).getTopics();
    verify( consumerInputMetaSpy ).isAutoCommit();

    verify( consumerInputMetaSpy, never() ).getDirectBootstrapServers();
    verify( consumerInputMetaSpy, never() ).getBatchSize();

    kafkaUtilsMockedStatic.verify( () -> KafkaUtils.createDirectStream(
      (JavaStreamingContext) isNull(), any( LocationStrategy.class ), any( ConsumerStrategy.class ) ) );
  }

  @SuppressWarnings( "ResultOfMethodCallIgnored" ) @Test
  public void testBuildStreamDirectBootstrapServers() {
    consumerInputMetaSpy.setConnectionType( KafkaConsumerInputMeta.ConnectionType.DIRECT );

    kafkaSparkOperation.buildStream();
    verify( consumerInputMetaSpy ).getDirectBootstrapServers();
    verify( consumerInputMetaSpy, never() ).getNamedClusterService();

    kafkaUtilsMockedStatic.verify( () -> KafkaUtils.createDirectStream(
      (JavaStreamingContext) isNull(), any( LocationStrategy.class ), any( ConsumerStrategy.class ) ) );
  }
}
