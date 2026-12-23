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

import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.trans.steps.amqp.AmqpClient;
import com.pentaho.di.trans.steps.amqp.AmqpConsumerMeta;
import com.pentaho.di.trans.steps.amqp.AmqpMeta;
import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.GetResponse;
import org.apache.spark.SparkContext;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.storage.StorageLevel;
import org.apache.spark.streaming.receiver.Receiver;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.core.util.StringUtil;
import scala.Tuple4;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.security.KeyManagementException;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.security.UnrecoverableKeyException;
import java.security.cert.CertificateException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

public class AmqpSparkReceiver extends Receiver<Tuple4> {

  protected transient Channel channel;
  protected transient String queueName;
  protected transient AmqpClient client;
  private Map<String, String> params;
  private Map<String, String> headers;
  private boolean matchAnyHeader;
  private String operationUUID;
  private int messageDataType;

  public AmqpSparkReceiver( Map<String, String> params, Map<String, String> headers, boolean matchAnyHeader,
                            String operationUUID, int messageDataType ) {
    super( StorageLevel.MEMORY_ONLY() );
    this.params = params;
    this.headers = headers;
    this.matchAnyHeader = matchAnyHeader;
    this.operationUUID = operationUUID;
    this.messageDataType = messageDataType;
  }

  @Override public void onStart() {
    try {
      client = createClient( params );

      client.connectWithRetry( null );

      queueName = client.declareQueue( params.get( AmqpConsumerMeta.QUEUE_NAME ), true, false, false );

      BuiltinExchangeType exchangeType = BuiltinExchangeType.valueOf( params.get( AmqpMeta.EXCHANGE_TYPE ) );

      client.declareExchange( params.get( AmqpMeta.EXCHANGE_NAME ), exchangeType, true, false );

      List<String> routingKeys = null;
      if ( !StringUtil.isEmpty( params.get( AmqpConsumerMeta.ROUTING_KEYS ) ) ) {
        routingKeys =
          Arrays.stream(
            params.get( AmqpConsumerMeta.ROUTING_KEYS ).split( "," ) ).collect( Collectors.toList() );
      }

      client
        .queueBind(
          params.get( AmqpMeta.EXCHANGE_NAME ), exchangeType, queueName, routingKeys, headers, matchAnyHeader );

      channel = client.getChannel();

    } catch ( URISyntaxException | NoSuchAlgorithmException | KeyManagementException | CertificateException
              | UnrecoverableKeyException | KeyStoreException | TimeoutException | IOException e ) {
      OperationErrorEvent.sendEvent( getContext(), operationUUID, e );
      return;
    }

    try {
      new Thread( this::receiveMessages ).start();
    } catch ( Exception e ) {
      OperationErrorEvent.sendEvent( getContext(), operationUUID, e );
      restart( "Exception caught; restarting", e );
    }
  }

  AmqpClient createClient( Map<String, String> params )
    throws NoSuchAlgorithmException, KeyManagementException, URISyntaxException {
    return new AmqpClient( params );
  }

  JavaSparkContext getContext() {
    return JavaSparkContext.fromSparkContext( SparkContext.getOrCreate() );
  }

  @Override public void onStop() {
    try {
      channel.close();
    } catch ( TimeoutException | IOException e ) {
      OperationErrorEvent.sendEvent( getContext(), operationUUID, e );
    }
  }

  void receiveMessages() {

    try {
      while ( !isStopped() ) {
        GetResponse response = channel.basicGet( queueName, false );
        if ( null != response ) {
          storeAndAck( response );
        }
      }
    } catch ( IOException e ) {
      OperationErrorEvent.sendEvent( getContext(), operationUUID, e );
      restart( "IOException, restarting", e );
    }
  }

  private void storeAndAck( GetResponse response ) throws IOException {
    try {

      store( new Tuple4(
        response.getEnvelope().getExchange(),
        response.getEnvelope().getRoutingKey(),
        queueName,
        decodeMessageBody( response.getBody() ) ) );
      channel.basicAck( response.getEnvelope().getDeliveryTag(), false );
    } catch ( Exception e ) {
      OperationErrorEvent.sendEvent( getContext(), operationUUID, e );
      channel.basicNack( response.getEnvelope().getDeliveryTag(), false, true );
    }
  }

  private Object decodeMessageBody( byte[] messageBody ) {
    if ( this.messageDataType == ValueMetaInterface.TYPE_STRING ) {
      return new String( messageBody, StandardCharsets.UTF_8 );
    } else {
      return messageBody;
    }
  }
}
