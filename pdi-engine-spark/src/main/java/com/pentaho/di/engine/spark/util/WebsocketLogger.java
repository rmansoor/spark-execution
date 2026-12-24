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

package com.pentaho.di.engine.spark.util;

import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.trans.websocket.SessionConfigurator;
import org.pentaho.di.core.logging.KettleLogStore;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.events.LogEvent;
import org.pentaho.di.engine.api.model.ModelType;
import com.pentaho.di.engine.spark.remote.MessageDecoder;
import com.pentaho.di.engine.spark.remote.MessageEncoder;
import org.pentaho.di.engine.api.remote.RemoteSource;
import org.pentaho.di.engine.api.reporting.LogEntry;
import org.pentaho.di.engine.api.reporting.LogLevel;

import jakarta.websocket.ClientEndpointConfig;
import jakarta.websocket.ContainerProvider;
import jakarta.websocket.Endpoint;
import jakarta.websocket.EndpointConfig;
import jakarta.websocket.Session;
import jakarta.websocket.WebSocketContainer;

import java.io.Closeable;
import java.io.IOException;
import java.net.URI;
import java.util.Collections;

/**
 * Simpler logging mechanism for sending websocket messages
 */
public class WebsocketLogger implements Closeable, WebsocketLoggerInterface {

  public static final int REPLAY_BUFFER_MAX_AGE = 30;
  public static final int REPLAY_BUFFER_MAX_SIZE = 1000;

  private String requestId;
  private String daemonUrl;
  private String keytab;
  private String principal;

  private LogChannelInterface log;
  private Session session;

  public WebsocketLogger() {
    // There may be a better way to inject these properties; but the easiest thing for right now is to leverage
    // system variables; if we are going to use this across the application we may want find a better way to create
    // this class and inject these properties.
    this.requestId = System.getProperty( "log.daemon.requestId" );
    this.daemonUrl = System.getProperty( "log.daemon.url" );
    this.keytab = System.getProperty( "log.daemon.keytab" );
    this.principal = System.getProperty( "log.daemon.principal" );

    log = KettleLogStore.getLogChannelInterfaceFactory().create( SparkTuningInjector.class );
  }

  @Override
  public void error( String msg ) {
    logMessage( msg, LogLevel.ERROR );
  }

  @Override
  public void minimal( String msg ) {
    logMessage( msg, LogLevel.MINIMAL );
  }

  @Override
  public void basic( String msg ) {
    logMessage( msg, LogLevel.BASIC );
  }

  @Override
  public void detailed( String msg ) {
    logMessage( msg, LogLevel.DETAILED );
  }

  @Override
  public void debug( String msg ) {
    logMessage( msg, LogLevel.DEBUG );
  }

  @Override
  public void trace( String msg ) {
    logMessage( msg, LogLevel.TRACE );
  }

  // Creates transformation log message
  private void logMessage( String message, LogLevel level ) {
    try {
      // Create session on the fly
      if ( session == null ) {
        session = createSession();
      }

      RemoteSource source = new RemoteSource( requestId, ModelType.TRANSFORMATION, requestId );
      LogEntry logEntry = LogEntry.LogEntryBuilder
        .aLogEntry()
        .withMessage( message )
        .withLogLevel( level )
        .build();

      // Send Log Message
      session.getBasicRemote().sendObject( new LogEvent( source, logEntry ) );

    } catch ( Exception e ) {
      // IF for some reason there is an error sending the message log it locally at least.
      log.logError( message );
    }
  }

  private Session createSession() {
    try {
      WebSocketContainer websocketSupplier = ContainerProvider.getWebSocketContainer();
      URI uri = new URI( daemonUrl );
      ClientEndpointConfig.Configurator configurator = new SessionConfigurator( uri, keytab, principal );

      ClientEndpointConfig endpointConfig = ClientEndpointConfig.Builder.create()
        .encoders( Collections.singletonList( MessageEncoder.class ) )
        .decoders( Collections.singletonList( MessageDecoder.class ) )
        .configurator( configurator )
        .build();

      session = websocketSupplier.connectToServer( new NoOpEndpoint(), endpointConfig, uri );
      return session;
    } catch ( Exception e ) {
      throw new SparkEngineException( e );
    }
  }

  @Override
  public void close() throws IOException {
    if ( session != null ) {
      session.close();
    }
  }

  public class NoOpEndpoint extends Endpoint {
    @Override
    public void onOpen( Session session, EndpointConfig endpointConfig ) {
      // Session needs an endpoint but this session will be send only;
      // in other words this endpoint does not need to do anything
    }
  }

}
