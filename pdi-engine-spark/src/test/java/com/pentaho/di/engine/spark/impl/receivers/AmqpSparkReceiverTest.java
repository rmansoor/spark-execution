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

package com.pentaho.di.engine.spark.impl.receivers;

import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.trans.steps.amqp.AmqpClient;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.GetResponse;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.pentaho.di.core.row.ValueMetaInterface;
import scala.Tuple4;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.pentaho.di.trans.steps.amqp.AmqpConsumerMeta.QUEUE_NAME;
import static com.pentaho.di.trans.steps.amqp.AmqpConsumerMeta.ROUTING_KEYS;
import static com.pentaho.di.trans.steps.amqp.AmqpMeta.EXCHANGE_NAME;
import static com.pentaho.di.trans.steps.amqp.AmqpMeta.EXCHANGE_TYPE;
import static com.pentaho.di.trans.steps.amqp.AmqpMeta.HOSTNAME;
import static com.pentaho.di.trans.steps.amqp.AmqpMeta.PASSWORD;
import static com.pentaho.di.trans.steps.amqp.AmqpMeta.SSL_ENABLED;
import static com.pentaho.di.trans.steps.amqp.AmqpMeta.USERNAME;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyBoolean;
import static org.mockito.Mockito.anyLong;
import static org.mockito.Mockito.anyMap;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

public class AmqpSparkReceiverTest extends BaseSparkTest {

  private static final String JUST_Q = "Just_Q";
  private static final String STOCK = "Stock";

  private static Map<String, String> params;
  private static Map<String, String> headers;
  private static List<String> routingKeyList;
  private boolean matchAnyHeader = true;
  private boolean durable = true;
  private boolean exclusive = false;
  private boolean autoDelete = false;
  private long deliveryTag = 1;

  @Before
  public void setUp() throws Exception {
    params = new HashMap<>();
    params.put( HOSTNAME, "amqp://Encom.com:42424" );
    params.put( USERNAME, "Alan1" );
    params.put( PASSWORD, "Tron" );
    params.put( EXCHANGE_NAME, STOCK );
    params.put( EXCHANGE_TYPE, "DIRECT" );
    params.put( ROUTING_KEYS, "OneKey,TwoKey,Monkey" );
    routingKeyList = Arrays.stream( params.get( ROUTING_KEYS ).split( "," ) ).collect( Collectors.toList() );
    params.put( SSL_ENABLED, "false" );
    params.put( QUEUE_NAME, JUST_Q );

    headers = new HashMap<>();
    headers.put( "header1", "headerVal1" );
    headers.put( "header2", "headerVal2" );
  }

  @After
  public void tearDown() throws Exception {
  }

  @Test
  public void testOnStart() throws Exception {
    // Usually mocking classes you don't own is bad; in this case we can be pretty sure what it will always return
    Channel mockChannel = mock( Channel.class );

    AmqpSparkReceiver receiver = spy( new AmqpSparkReceiver( params, headers, matchAnyHeader, "OperationID",
      ValueMetaInterface.TYPE_STRING ) );
    AmqpClient mockClient = mock( AmqpClient.class );
    doReturn( mockClient ).when( receiver ).createClient( anyMap() );
    doReturn( JUST_Q ).when( mockClient ).declareQueue( JUST_Q, durable, exclusive, autoDelete );
    doReturn( mockChannel ).when( mockClient ).getChannel();

    doNothing().when( mockClient ).connectWithRetry( null );
    doReturn( true ).when( receiver ).isStopped();

    receiver.onStart();
    verify( mockClient ).declareQueue( JUST_Q, durable, exclusive, autoDelete );
    verify( mockClient ).declareExchange( STOCK, BuiltinExchangeType.DIRECT, durable, autoDelete );
    verify( mockClient ).queueBind( STOCK, BuiltinExchangeType.DIRECT, JUST_Q, routingKeyList, headers,
      matchAnyHeader );
    verify( mockClient ).getChannel();
  }

  @Test
  public void testGetResponse() throws Exception {
    // Usually mocking classes you don't own is bad; in this case we can be pretty sure what it will always return
    Channel mockChannel = mock( Channel.class );
    doReturn( buildGetResponse() ).when( mockChannel ).basicGet( JUST_Q, false );
    doNothing().doThrow( new IOException() ).when( mockChannel ).basicAck( anyLong(), anyBoolean() );

    AmqpSparkReceiver receiver = spy( new AmqpSparkReceiver( params, headers, matchAnyHeader, "OperationID",
      ValueMetaInterface.TYPE_STRING ) );
    receiver.channel = mockChannel;
    receiver.queueName = JUST_Q;

    doReturn( false ).doReturn( false ).doReturn( true ).when( receiver ).isStopped();
    doNothing().when( receiver ).store( any( Tuple4.class ) );

    receiver.receiveMessages();
    verify( mockChannel, times( 2 ) ).basicGet( JUST_Q, false );
    verify( receiver, times( 2 ) ).store( new Tuple4( STOCK, "Monkey", JUST_Q, "MessageBody" ) );
    verify( mockChannel, times( 2 ) ).basicAck( deliveryTag, false );
    verify( mockChannel ).basicNack( deliveryTag, false, true );
  }

  @Test
  public void testGetResponseBinary() throws Exception {
    // Usually mocking classes you don't own is bad; in this case we can be pretty sure what it will always return
    Channel mockChannel = mock( Channel.class );
    doReturn( buildGetResponse() ).when( mockChannel ).basicGet( JUST_Q, false );
    doNothing().doThrow( new IOException() ).when( mockChannel ).basicAck( anyLong(), anyBoolean() );

    AmqpSparkReceiver receiver = spy( new AmqpSparkReceiver( params, headers, matchAnyHeader, "OperationID",
      ValueMetaInterface.TYPE_BINARY ) );
    receiver.channel = mockChannel;
    receiver.queueName = JUST_Q;

    ArgumentCaptor<Tuple4> tuple4ArgumentCaptor = ArgumentCaptor.forClass( Tuple4.class );
    doReturn( false ).doReturn( false ).doReturn( true ).when( receiver ).isStopped();
    doNothing().when( receiver ).store( tuple4ArgumentCaptor.capture() );

    receiver.receiveMessages();
    verify( mockChannel, times( 2 ) ).basicGet( JUST_Q, false );
    verify( receiver, times( 2 ) ).store( any( Tuple4.class ) );
    assertEquals( STOCK, tuple4ArgumentCaptor.getValue()._1() );
    assertEquals( "Monkey", tuple4ArgumentCaptor.getValue()._2() );
    assertEquals( JUST_Q, tuple4ArgumentCaptor.getValue()._3() );
    verify( mockChannel, times( 2 ) ).basicAck( deliveryTag, false );
    verify( mockChannel ).basicNack( deliveryTag, false, true );
  }

  @Test
  public void testGetResponseError() throws Exception {
    // Usually mocking classes you don't own is bad; in this case we can be pretty sure what it will always return
    Channel mockChannel = mock( Channel.class );
    IOException exception = new IOException();
    doThrow( exception ).when( mockChannel ).basicGet( JUST_Q, false );

    AmqpSparkReceiver receiver = spy( new AmqpSparkReceiver( params, headers, matchAnyHeader, "OperationID",
      ValueMetaInterface.TYPE_STRING ) );
    receiver.channel = mockChannel;
    receiver.queueName = JUST_Q;

    doReturn( false ).doReturn( true ).when( receiver ).isStopped();
    doNothing().when( receiver ).store( any( Tuple4.class ) );
    doNothing().when( receiver ).restart( anyString() );
    doNothing().when( receiver ).restart( anyString(), any( IOException.class ) );

    receiver.receiveMessages();
    verify( mockChannel, times( 1 ) ).basicGet( JUST_Q, false );
    verify( receiver ).restart( "IOException, restarting", exception );
  }

  @Test
  public void testOnStop() throws Exception {
    // Usually mocking classes you don't own is bad; in this case we can be pretty sure what it will always return
    Channel mockChannel = mock( Channel.class );

    AmqpSparkReceiver receiver = spy( new AmqpSparkReceiver( params, headers, matchAnyHeader, "OperationID",
      ValueMetaInterface.TYPE_STRING ) );
    receiver.channel = mockChannel;
    receiver.onStop();
    verify( mockChannel ).close();
  }

  private GetResponse buildGetResponse() {
    return new GetResponse(
      new Envelope( deliveryTag, false, STOCK, "Monkey" ),
      new AMQP.BasicProperties.Builder().build(), "MessageBody".getBytes(), 1 );
  }
}
