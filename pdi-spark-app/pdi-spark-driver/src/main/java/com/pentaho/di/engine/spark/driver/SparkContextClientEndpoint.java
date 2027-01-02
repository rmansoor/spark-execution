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

package com.pentaho.di.engine.spark.driver;

import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.trans.websocket.SessionConfigurator;
import jakarta.websocket.ClientEndpointConfig;
import jakarta.websocket.CloseReason;
import jakarta.websocket.ContainerProvider;
import jakarta.websocket.Endpoint;
import jakarta.websocket.EndpointConfig;
import jakarta.websocket.MessageHandler;
import jakarta.websocket.Session;
import jakarta.websocket.WebSocketContainer;
import org.apache.hadoop.security.UserGroupInformation;
import org.pentaho.di.engine.api.remote.DriverSessionClosed;
import org.pentaho.di.engine.api.remote.ExecutionFetchRequest;
import org.pentaho.di.engine.api.remote.ExecutionRequest;
import org.pentaho.di.engine.api.remote.Message;
import com.pentaho.di.engine.spark.remote.MessageDecoder;
import com.pentaho.di.engine.spark.remote.MessageEncoder;
import org.pentaho.di.engine.api.remote.StopMessage;
import org.pentaho.di.i18n.BaseMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.security.PrivilegedExceptionAction;
import java.util.Collections;
import java.util.LinkedList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Supplier;

/**
 * Driver Endpoint handles messages between the driver and the daemon.
 * <p>
 * <p>Messages from Daemon to Driver</p>
 * <ul>
 * <li>Execution RequestHandler</li>
 * <li>Stop Message</li>
 * </ul>
 * <p>
 * <p>Messages from Driver to Daemon</p>
 * <ul>
 * <li>Metrics Event</li>
 * <li>Log Event</li>
 * <li>Status Event</li>
 * <li>Error Event</li>
 * <li>Execution Fetch RequestHandler</li>
 * <li>Stop Message</li>
 * <li>Driver Session Close</li>
 * </ul>
 */
public class SparkContextClientEndpoint extends Endpoint {
  private static final Class<?> PKG = SparkContextClientEndpoint.class;
  private static final Logger LOG = LoggerFactory.getLogger( SparkContextClientEndpoint.class );

  //messages
  private static final String MSG_IGN_UNEXP_TYPE = "SparkContextClientEndpoint.MessageIgnored";
  private static final String SESS_CLOSED = "SparkContextClientEndpoint.SessionClosed";
  private static final String SHT_DWN_REQ_EXEC = "SparkContextClientEndpoint.ShuttingDown";
  private static final String UNEXPECTED_ERROR = "SparkContextClientEndpoint.UnexpectedError";
  private static final String SETTING_SYSTEM_PROPERTY = "SparkContextClientEndpoint.SettingSystemProperty";

  private static final String LOG_DAEMON_REQUEST_ID = "log.daemon.requestId";
  private static final String LOG_DAEMON_URL = "log.daemon.url";
  private static final String LOG_DAEMON_KEYTAB = "log.daemon.keytab";
  private static final String LOG_DAEMON_PRINCIPAL = "log.daemon.principal";
  private final SparkContextDriver sparkContextDriver;
  private final Object lock;
  private final ExecutorService executor;
  private Session daemonSrvSession = null;
  private LinkedList<RequestHandler> requestQueue;
  private int driverWebsocketMaxMessageBufferSize;
  private boolean firsRequest = true;
  private UserGroupInformation ugi = null;

  SparkContextClientEndpoint( SparkWebSocketMain.ArgHandler args, SparkContextDriver sparkContextDriver ) {
    try {
      this.sparkContextDriver = sparkContextDriver;
      this.requestQueue = new LinkedList<>();
      this.lock = new Object();
      if ( sparkContextDriver.getMaxRequestThread() <= 0 ) {
        this.executor = Executors.newCachedThreadPool();
      } else if ( sparkContextDriver.getMaxRequestThread() == 1 ) {
        this.executor = Executors.newSingleThreadExecutor();
      } else {
        this.executor = Executors.newFixedThreadPool( sparkContextDriver.getMaxRequestThread() );
      }

      this.driverWebsocketMaxMessageBufferSize = args.driverWebsocketMaxMessageBufferSize;

      URI uri = new URI( sparkContextDriver.getDaemonURL() );
      Supplier<WebSocketContainer> websocketSupplier = ContainerProvider::getWebSocketContainer;

      System.setProperty( LOG_DAEMON_REQUEST_ID, args.requestId );
      System.setProperty( LOG_DAEMON_URL, sparkContextDriver.getDaemonURL() );
      System.setProperty( LOG_DAEMON_KEYTAB, sparkContextDriver.getDriverSecurityKeyTab() );
      System.setProperty( LOG_DAEMON_PRINCIPAL, sparkContextDriver.getDriverSecurityPrincipal() );

      if ( LOG.isDebugEnabled() ) {
        for ( String key : new String[] { LOG_DAEMON_REQUEST_ID, LOG_DAEMON_URL, LOG_DAEMON_KEYTAB,
          LOG_DAEMON_PRINCIPAL } ) {
          LOG.debug( BaseMessages.getString( PKG, SETTING_SYSTEM_PROPERTY,
            key, System.getProperty( key ) ) );
        }
      }

      // S2: the driver token (PDI_DAEMON_TOKEN) and, for wss, the daemon's own CA (PDI_DAEMON_CA)
      WebSocketContainer container = websocketSupplier.get();
      com.crosswalkdata.di.engine.spark.driver.DaemonCallback.configure( container, uri, System::getenv );
      container.connectToServer( this, ClientEndpointConfig.Builder.create()
        .encoders( Collections.singletonList( MessageEncoder.class ) )
        .decoders( Collections.singletonList( MessageDecoder.class ) )
        .configurator( com.crosswalkdata.di.engine.spark.driver.DaemonCallback.withToken(
          new SessionConfigurator( uri, sparkContextDriver.getDriverSecurityKeyTab(),
            sparkContextDriver.getDriverSecurityPrincipal() ), System.getenv( "PDI_DAEMON_TOKEN" ) ) )
        .build(), uri );
    } catch ( Exception e ) {
      throw new SparkEngineException( e );
    }
  }

  @Override public void onOpen( Session session, EndpointConfig endpointConfig ) {
    daemonSrvSession = session;
    daemonSrvSession.setMaxTextMessageBufferSize( driverWebsocketMaxMessageBufferSize );
    daemonSrvSession.setMaxBinaryMessageBufferSize( driverWebsocketMaxMessageBufferSize );

    daemonSrvSession.addMessageHandler( new MessageHandler.Whole<Message>() {
      /**
       * Callback hook for Message Events. This method will be invoked when the server send a message.
       *
       * @param message The text message
       */
      @Override
      public void onMessage( Message message ) {
        try {
          synchronized ( lock ) {
            RequestHandler requestHandler;
            if ( message instanceof ExecutionRequest ) {
              requestHandler =
                new ExecutionRequestHandler( sparkContextDriver, daemonSrvSession, (ExecutionRequest) message );
              if ( firsRequest ) {
                sparkContextDriver
                  .setDriverProperties( ( (ExecutionRequest) message ).getActingPrincipal(),
                    ( (ExecutionRequest) message ).isToReuseSparkContext() );
                firsRequest = false;
                sparkContextDriver.firstRequestReceived();
              }
            } else if ( message instanceof StopMessage ) {
              requestHandler =
                new StopMessageRequestHandler( sparkContextDriver, daemonSrvSession, (StopMessage) message );
            } else {
              LOG.atError().log( BaseMessages.getString( PKG, MSG_IGN_UNEXP_TYPE ) );
              return;
            }
            sparkContextDriver.newExecuteRequest( requestHandler );
            if ( sparkContextDriver.isContextReady() ) {
              submitRequest( requestHandler );
            } else {
              //lets put in the queue for now
              addToQueue( requestHandler );
            }
          }
        } catch ( Exception e ) {
          throw new SparkEngineException( e );
        }
      }
    } );
  }

  @Override
  public void onClose( Session userSession, CloseReason reason ) {
    shutdown();
    requestQueue.clear();
    requestQueue = null;
    daemonSrvSession = null;
  }

  @Override
  public void onError( Session userSession, Throwable thr ) {
    throw new SparkEngineException( thr );
  }

  public void sendMessage( ExecutionFetchRequest request ) {
    sessionValid();
    try {
      daemonSrvSession.getBasicRemote().sendObject( request );
    } catch ( Exception e ) {
      throw new SparkEngineException( e );
    }
  }

  /**
   * Sends a message to the daemon server indicating that the driver session was closed.
   *
   * @param userId      driver session user identification
   * @param closeReason reason for closing the session
   */
  public void sendDriverSessionClosed( String userId, String closeReason ) {
    sessionValid();
    try {
      daemonSrvSession.getBasicRemote().sendObject(
        new DriverSessionClosed( userId, closeReason ) );
    } catch ( Exception e ) {
      throw new SparkEngineException( e );
    }
  }

  /**
   * Validates if the session between driver and the daemon server is open.
   */
  public void sessionValid() {
    if ( daemonSrvSession == null || !daemonSrvSession.isOpen() ) {
      throw new SparkEngineException( BaseMessages.getString( PKG, SESS_CLOSED ) );
    }
  }

  /**
   * Sends a close message to daemon server with the reason.
   */
  void close( String closeReason ) {
    sessionValid();
    try {
      daemonSrvSession.close( new CloseReason( CloseReason.CloseCodes.NORMAL_CLOSURE, closeReason ) );
    } catch ( Exception e ) {
      throw new SparkEngineException( e );
    }
  }

  /**
   * Add the request to the queue. This happens only at init time while Spark engine is being initialized
   */
  private void addToQueue( RequestHandler requestHandler ) {
    requestQueue.add( requestHandler );
  }

  /**
   * Submits all the requests in the queue.
   */
  public void submitRequestInQueue() {
    synchronized ( lock ) {
      for ( RequestHandler requestHandler : requestQueue ) {
        submitRequest( requestHandler );
      }
      requestQueue.clear();
    }
  }

  private void submitRequest( RequestHandler requestHandler ) {
    if ( requestHandler instanceof ExecutionRequestHandler ) {
      submitRequest( (ExecutionRequestHandler) requestHandler );
    } else {
      //Stop Message Handler
      submitRequest( (StopMessageRequestHandler) requestHandler );
    }
  }

  private void submitRequest( ExecutionRequestHandler executionRequestHandler ) {
    executor.submit( () -> {
      try {
        ugi.doAs( (PrivilegedExceptionAction<Void>) () -> {
          executionRequestHandler.execute();
          return null;
        } );
      } catch ( IOException | InterruptedException e ) {
        LOG.atError().log( BaseMessages.getString( PKG, UNEXPECTED_ERROR ), e );
      }
    } );
  }

  private void submitRequest( StopMessageRequestHandler stopMessageHandler ) {
    executor.submit( stopMessageHandler::execute );
  }

  private void shutdown() {
    if ( executor != null && !executor.isShutdown() ) {
      try {
        LOG.atDebug().log( BaseMessages.getString( PKG, SHT_DWN_REQ_EXEC ) );
        executor.shutdown();
      } finally {
        if ( !executor.isTerminated() ) {
          executor.shutdownNow();
        }
      }
    }
  }

  public void setUserGroupInformation( UserGroupInformation ugi ) {
    this.ugi = ugi;
  }
}
