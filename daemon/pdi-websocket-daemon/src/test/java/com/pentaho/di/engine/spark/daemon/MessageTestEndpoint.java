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

package com.pentaho.di.engine.spark.daemon;

import org.pentaho.di.engine.api.remote.Message;
import com.pentaho.di.engine.spark.remote.MessageDecoder;
import com.pentaho.di.engine.spark.remote.MessageEncoder;
import org.pentaho.di.engine.api.remote.StopMessage;

import jakarta.websocket.ClientEndpoint;
import jakarta.websocket.Endpoint;
import jakarta.websocket.EndpointConfig;
import jakarta.websocket.MessageHandler;
import jakarta.websocket.Session;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Created by ccaspanello on 8/3/17.
 */
@ClientEndpoint( encoders = MessageEncoder.class, decoders = MessageDecoder.class )
public class MessageTestEndpoint extends Endpoint {

  private CompletableFuture<List<Message>> result;
  private List<Message> messages;

  public MessageTestEndpoint( CompletableFuture<List<Message>> result ) {
    this.result = result;
    this.messages = new ArrayList<>();
  }


  @Override
  public void onOpen( Session session, EndpointConfig config ) {
    session.addMessageHandler( new MessageHandler.Whole<Message>() {
      @Override
      public void onMessage( Message message ) {
        messages.add( message );
        if ( message instanceof StopMessage ) {
          result.complete( messages );
        }
      }
    } );
  }
}
