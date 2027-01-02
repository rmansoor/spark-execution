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

package com.pentaho.di.engine.spark.daemon.spark;

import com.google.common.base.Predicates;
import com.google.common.collect.Iterables;
import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import com.pentaho.di.engine.spark.daemon.config.MessageLoader;
import com.pentaho.di.engine.spark.daemon.config.SpringBootConfigurator;
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.SparkResourceManagerService;
import com.pentaho.di.engine.spark.daemon.session.RequestData;
import com.pentaho.di.engine.spark.daemon.session.SessionHelper;
import com.pentaho.di.engine.spark.daemon.session.SessionTracker;
import com.pentaho.di.engine.spark.daemon.validation.ValidatorHelper;
import org.apache.spark.launcher.SparkAppHandle;
import org.pentaho.di.engine.api.events.ErrorEvent;
import org.pentaho.di.engine.api.events.LogEvent;
import org.pentaho.di.engine.api.events.MetricsEvent;
import org.pentaho.di.engine.api.events.PDIEvent;
import org.pentaho.di.engine.api.events.StatusEvent;
import org.pentaho.di.engine.api.model.ModelType;
import org.pentaho.di.engine.api.remote.DriverSessionClosed;
import org.pentaho.di.engine.api.remote.ExecutionFetchRequest;
import org.pentaho.di.engine.api.remote.ExecutionRequest;
import org.pentaho.di.engine.api.remote.Message;
import com.pentaho.di.engine.spark.remote.MessageDecoder;
import com.pentaho.di.engine.spark.remote.MessageEncoder;
import org.pentaho.di.engine.api.remote.RemoteSource;
import org.pentaho.di.engine.api.remote.StopMessage;
import org.pentaho.di.engine.api.reporting.LogEntry;
import org.pentaho.di.engine.api.reporting.LogLevel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import jakarta.websocket.CloseReason;
import jakarta.websocket.EncodeException;
import jakarta.websocket.OnClose;
import jakarta.websocket.OnError;
import jakarta.websocket.OnMessage;
import jakarta.websocket.OnOpen;
import jakarta.websocket.Session;
import jakarta.websocket.server.ServerEndpoint;

import java.io.EOFException;
import java.io.IOException;
import java.net.ConnectException;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

import org.pentaho.di.engine.api.remote.StopMessage.Status;
import static org.pentaho.di.engine.api.remote.StopMessage.Status.SESSION_KILLED;

/**
 * Endpoint for handling PDI Transformations (KTR) executions requests with Adaptive Execution Layer (AEL) and Spark
 * Architecture. This endpoint reuses the Spark Context for different execution request.
 * <p>
 * <p>Messages from Client to Daemon</p>
 * <ul>
 * <li>Execution Request</li>
 * <li>Stop Message</li>
 * </ul>
 * <p>
 * <p>Messages from Daemon to Driver</p>
 * <ul>
 * <li>Execution Request</li>
 * <li>Stop Message</li>
 * </ul>
 * <p>
 * <p>Messages from Driver to Daemon</p>
 * <ul>
 * <li>Metrics Event</li>
 * <li>Log Event</li>
 * <li>Status Event</li>
 * <li>Error Event</li>
 * <li>Execution Fetch Request</li>
 * <li>Stop Message</li>
 * <li>Driver Session Close</li>
 * </ul>
 * <p>
 * <p>Messages from Daemon to Client</p>
 * <ul>
 * <li>Metrics Event</li>
 * <li>Log Event</li>
 * <li>Status Event</li>
 * <li>Error Event</li>
 * <li>Stop Message</li>
 * </ul>
 *
 * @author fcamara
 */
@Service
@ServerEndpoint( value = "/execution", decoders = MessageDecoder.class,
  encoders = MessageEncoder.class,
  configurator = SpringBootConfigurator.class )
@SuppressWarnings( "unused" )
public class RequestServerEndpoint {
  private static final Logger LOG = LoggerFactory.getLogger( RequestServerEndpoint.class );
  private static final MessageLoader MESSAGE_LOADER = new MessageLoader( RequestServerEndpoint.class );

  private static final String REQUEST_UUID = "REQUEST_UUID";
  private static final String USER_ID = "USER_IDENTIFICATION";
  private static final String CLIENT_LOST_FIRST_MSG_LOGGED = "CLIENT_LOST_FIRST_MSG_LOGGED";
  private static final String STOP_ALREADY_SENT_TO_CLIENT = "STOP_ALREADY_SENT_TO_CLIENT";
  private static final String SPARK_HANDLER = "SPARK_APP_ HANDLE";
  private static final String DRIVER_SESSION_CONNECTED_SIGNAL = "DRIVER_SESSION_CONNECTED_SIGNAL";

  //messages
  private static final String CON_RST_PEER = "RequestServerEndpoint.ConnectionResetByPeer";
  private static final String SPARK_SESSION_KILLED_MSG = "RequestServerEndpoint.SparkSessionKilled";
  private static final String DRIVER_SESSION_TIMEOUT = "RequestServerEndpoint.DriverSessionExpired";
  private static final String EXECUTION_ALREADY_FINISHED = "RequestServerEndpoint.ExecutionAlreadyFinished";
  private static final String UNABLE_T_SEND_STOP = "RequestServerEndpoint.UnableToSendStopMsgToDriver";
  private static final String DRV_SESS_TOUT_ERROR = "RequestServerEndpoint.DriverSessionTimeoutError";
  private static final String DRV_STB_CON_ET = "RequestServerEndpoint.DriverEstablishedConnection";
  private static final String DRV_STB_TOUT_EXP = "RequestServerEndpoint.DriverSessionTimeoutExpired";
  private static final String ST_DRV_SESS_MNT = "RequestServerEndpoint.StartingDriverSessionMonitor";
  private static final String UNB_STP_MSG_AFT_SESS_KLD =
    "RequestServerEndpoint.UnableToSendStopMessageToClientSessionKilled";
  private static final String UNB_STP_MSG_AFT_ERROR_RUN_SPARK =
    "RequestServerEndpoint.UnableToSendStopMessageToClientErrorRunSpark";
  private static final String UNX_ERR_RUN_SPARK_JOB = "RequestServerEndpoint.UnexpectedErrorRunningSpark";
  private static final String UNX_ERR_PRC_DRV_REQ =
    "RequestServerEndpoint.UnexpectedErrorProcessingDriverReq";
  private static final String UNX_ERR_PRC_GNR_MSG =
    "RequestServerEndpoint.UnexpectedErrorProcessingEventMsg";
  private static final String UNX_ERR_PRC_STP_MSG =
    "RequestServerEndpoint.UnexpectedErrorProcessingStopMsg";
  private static final String ERROR_RUN_SPARK = "RequestServerEndpoint.ErrorRunningSpark";
  private static final String RCV_REQ_MSG = "RequestServerEndpoint.ReceivedRequestMsg";
  private static final String RCV_DRV_SESS_CLSD =
    "RequestServerEndpoint.ReceivedDriverSessionClosedMessage";
  private static final String RCV_STP_MSG_CLT = "RequestServerEndpoint.ReceivedStopFromClient";
  private static final String RCV_STP_MSG_DRV = "RequestServerEndpoint.ReceivedStopFromDriver";
  private static final String UNB_FWD_STP_MSG = "RequestServerEndpoint.UnableToForwardStopMessage";
  private static final String CLT_SESS_CLSD_NO_FWD_STP_MSG =
    "RequestServerEndpoint.ClientSessionAlreadyCloseStopWasntSentToClient";
  private static final String FND_TRANSF = "RequestServerEndpoint.FoundTransformation";
  private static final String RLS_DRV_SESS_MNT = "RequestServerEndpoint.ReleasingDriverSessionMonitor";
  private static final String RCV_DRV_FTCH_MSG = "RequestServerEndpoint.ReceivedDriverFetchMessage";
  private static final String RQST_MSG_NOT_FOUND = "RequestServerEndpoint.RequestMessageNotFound";
  private static final String CLT_SESSION_NOT_FOUND = "RequestServerEndpoint.ClientSessionNotFound";
  private static final String CLT_SESS_LST_EVENT_LST =
    "RequestServerEndpoint.ClientSessionWasLostEventWasntSent";
  private static final String CLT_SESS_LST_ALL_EVENT_LST =
    "RequestServerEndpoint.ClientSessionLostAllEventsNotSent";
  private static final String REQ_ID = "RequestServerEndpoint.requestID";
  private static final String HDL_PDI_EVENT = "RequestServerEndpoint.handlePDIEvent";
  private static final String WBSCK_EXCPT = "RequestServerEndpoint.WebsocketException";
  private static final String LST_CLT_CON = "RequestServerEndpoint.LostConnectionWithClient";
  private static final String SESS_CLSD_ABRUPTLY = "RequestServerEndpoint.SessionClosedAbruptly";
  private static final String ERROR_CLS_SESS = "RequestServerEndpoint.ErrorClosingSession";
  private static final String SESS_CLSD_REASON = "RequestServerEndpoint.SessionClosedReason";
  private static final String WAIT_DRIVER_2_SEND_STP_MSG =
    "RequestServerEndpoint.SessionWaitingForDriverInitToSendStopMessage";
  private static final String FINISHED_WAIT_DRIVER_2_SEND_STP_MSG =
    "RequestServerEndpoint.SessionFinishedWaitingFromDriverSendingStop";
  private static final String CONNECTED_MSG = "RequestServerEndpoint.Connected";
  private static final String SPARK_GLOBAL_SETTING_LOG_TEMPLATE = "RequestServerEndpoint.GlobalSettingLogTemplate";
  private static final String MSG_GLOBAL_SPARK_SETTING_EMPTY = "RequestServerEndpoint.GlobalSparkSettingEmpty";
  private static final String CANCEL_BEFORE_SUBMIT = "RequestServerEndpoint.CancelBeforeSubmit";
  private static final String CANCEL_DURING_SUBMIT = "RequestServerEndpoint.CancelDuringSubmit";
  private static final String INVALID_REGEX = "RequestServerEndpoint.InvalidRegex";
  private static final String NO_REGEX_CONFIGURED = "RequestServerEndpoint.NoRegexConfigured";
  /**
   *  Property key used to look up the redaction regex from the runtime Spark properties map.
   *  The property is defined in application.properties.
   */
  protected static final String SPARK_REGEX_PROP = "spark.redaction.regex";

  /**
   * Mask substituted for sensitive configuration values in logs.
   * The number of asterisks is fixed and intentionally does not reflect the length of the actual value.
   */
  private static final String SENSITIVE_DATA_MASK = "*********(redacted)";
  private static final String BROKEN_PIPE = "Broken pipe";
  private final Object syncLock = new Object();

  @Autowired
  private SparkLaunchStrategy launchStrategy;
  @Autowired
  private ApplicationProperties config;
  @Autowired
  private SessionTracker sessionTracker;
  @Autowired
  private SessionHelper sessionHelper;
  @Autowired
  private SparkResourceManagerService sparkResourceManagerService;

  private static void initParameters( Session session ) {
    session.getUserProperties().put( CLIENT_LOST_FIRST_MSG_LOGGED, new AtomicBoolean( false ) );
    session.getUserProperties().put( STOP_ALREADY_SENT_TO_CLIENT, new AtomicBoolean( false ) );
  }

  private static boolean getAndSet( Session session, String parameter, boolean value ) {
    AtomicBoolean property = (AtomicBoolean) session.getUserProperties().get( parameter );
    return property.getAndSet( value );
  }

  private static void setSparkAppHandle( Session session, SparkAppHandle sparkAppHandle ) {
    session.getUserProperties().put( SPARK_HANDLER, sparkAppHandle );
  }

  private static CountDownLatch getDriverSessionEstablishedSignal( Session session ) {
    return (CountDownLatch) session.getUserProperties().get( DRIVER_SESSION_CONNECTED_SIGNAL );
  }

  private static void setDriverSessionEstablishedSignal( Session session ) {
    session.getUserProperties().put( DRIVER_SESSION_CONNECTED_SIGNAL, new CountDownLatch( 1 ) );
  }

  private static void removeDriverSessionEstablishedSignal( Session session ) {
    session.getUserProperties().remove( DRIVER_SESSION_CONNECTED_SIGNAL );
  }

  /**
   * Sets the "stop already sent to client" flag in the session atomically.
   *
   * @param session the websocket session
   * @param value the value to set
   * @return the previous value of the flag
   */
  public static boolean stopAlreadySentToClient( Session session, boolean value ) {
    return getAndSet( session, STOP_ALREADY_SENT_TO_CLIENT, value );
  }

  /**
   * Sets the "client lost first message logged" flag in the session atomically.
   *
   * @param session the websocket session
   * @param value the value to set
   * @return the previous value of the flag
   */
  public static boolean clientLostFirstMessageLogged( Session session, boolean value ) {
    return getAndSet( session, CLIENT_LOST_FIRST_MSG_LOGGED, value );
  }

  @OnOpen
  public void onOpen( Session session ) {
    LOG.atInfo().log( MESSAGE_LOADER.get( CONNECTED_MSG, session.getId() ) );
    session.setMaxTextMessageBufferSize( config.getDaemonWebsocketMaxMessageBufferSize() );
    session.setMaxBinaryMessageBufferSize( config.getDaemonWebsocketMaxMessageBufferSize() );

    initParameters( session );
  }

  @OnClose
  public void onClose( Session session, CloseReason closeReason ) {
    synchronized ( syncLock ) {
      String requestUUID = getRequestUUID( session );
      String userID = getUserID( session );
      LOG.atInfo().log( MESSAGE_LOADER.get( SESS_CLSD_REASON, session.getId(), closeReason, requestUUID, userID ) );
      // Store close reason in session user properties
      if ( userID != null ) {
        //if userID not null then this is a driver session
        closeAllClientSessionsFromDriver( session );
        sessionTracker.removeDriverSession( userID, session.getId() );
      } else if ( requestUUID != null ) {
        //if requestUUID not null then this is a client session
        RequestData requestData = sessionTracker.getRequestData( requestUUID );
        if( requestData != null ) {
          requestData.setClientCloseReason( closeReason );
        }
        sessionTracker.removeRequest( requestUUID );
      }
    }
  }

  @OnMessage
  public void onMessage( Message message, Session session ) throws ConnectException {
    if ( isDriverMessage( message ) && !driverMayConnect( session ) ) {
      refuseDriver( session );
      return;
    }
    if ( message instanceof MetricsEvent || message instanceof LogEvent || message instanceof StatusEvent
      || message instanceof ErrorEvent ) {
      handlePDIEvent( (PDIEvent) message, session );
    } else if ( message instanceof ExecutionRequest ) {
      handleRequestMessage( (ExecutionRequest) message, session );
    } else if ( message instanceof ExecutionFetchRequest ) {
      handleSparkRequestMessage( (ExecutionFetchRequest) message, session );
    } else if ( message instanceof StopMessage ) {
      handleStopMessage( (StopMessage) message, session );
    } else if ( message instanceof DriverSessionClosed ) {
      handleDriverSessionClosed( (DriverSessionClosed) message, session );
    }
  }

  /** Messages only a Spark driver sends: fetching its request, its events, its session closed. */
  static boolean isDriverMessage( Message message ) {
    return message instanceof PDIEvent || message instanceof ExecutionFetchRequest
      || message instanceof DriverSessionClosed;
  }

  /** Without a daemon token anyone may; with one, only a connection that showed it at the handshake (S2). */
  boolean driverMayConnect( Session session ) {
    if ( com.crosswalkdata.di.engine.spark.daemon.DriverToken.expected( config.getDriverTokenSecretRef() ) == null ) {
      return true;
    }
    return Boolean.TRUE.equals(
      session.getUserProperties().get( com.crosswalkdata.di.engine.spark.daemon.DriverToken.AUTHENTICATED ) );
  }

  private static void refuseDriver( Session session ) {
    LOG.atWarn().log( "Refused driver messages on session {}: no valid driver token", session.getId() );
    try {
      session.close( new CloseReason( CloseReason.CloseCodes.VIOLATED_POLICY, "driver token required" ) );
    } catch ( IOException e ) {
      LOG.atDebug().log( "Closing refused session {} failed: {}", session.getId(), e.getMessage() );
    }
  }

  @OnError
  public void onError( Session session, Throwable throwable ) {
    if ( throwable == null ) {
      return;
    }
    //BACKLOG-18598 avoid presenting the broken pipe error exception and just show info message
    if ( throwable.getCause() instanceof IOException
      && throwable.getCause().getMessage() != null && throwable.getCause().getMessage().indexOf( BROKEN_PIPE ) >= 0
      && session != null && !session.isOpen() ) {
      LOG.atInfo().log( MESSAGE_LOADER.get( ERROR_CLS_SESS, throwable.getCause().getMessage(), session.getId() ) );
    } else if ( throwable instanceof EOFException && session != null && session.isOpen() ) {
      // when driver session is closed abruptly
      LOG.atInfo().log( MESSAGE_LOADER.get( SESS_CLSD_ABRUPTLY, session.getId() ) );
      closeAllClientSessionsFromDriver( session );
    } else if ( throwable instanceof IOException && MESSAGE_LOADER.get( CON_RST_PEER )
      .equals( throwable.getMessage() ) ) {
      LOG.atError().log( MESSAGE_LOADER.get( LST_CLT_CON, throwable.getMessage() ) );
    } else {
      LOG.atError().log( MESSAGE_LOADER.get( WBSCK_EXCPT ), throwable );
    }
  }

  private void handlePDIEvent( PDIEvent message, Session session ) {
    Session clientSession = null;
    try {
      String requestId = ( (RemoteSource) message.getSource() ).getRequestUUID();
      LOG.atDebug().log( MESSAGE_LOADER.get( HDL_PDI_EVENT, message, session ) );
      LOG.atDebug().log( MESSAGE_LOADER.get( REQ_ID, requestId ) );

      captureErrorMessageIfPresent( message, requestId );

      clientSession = sessionTracker.fetchClientSessionByRequestId( requestId );
      //if the client session exists then send the event to the client
      //else log that the session has been lost
      if ( clientSession != null && clientSession.isOpen() ) {
        synchronized ( clientSession ) {
          if ( clientSession.isOpen() ) {
            clientSession.getBasicRemote().sendObject( message );
          } else {
            logClientSessionLost( session, message );
          }
        }
      } else {
        logClientSessionLost( session, message );
      }
    } catch ( Exception e ) {
      LOG.atWarn().log( MESSAGE_LOADER.get( UNX_ERR_PRC_GNR_MSG, message, session ) );
      onError( clientSession, e );
    }
  }

  /**
   * Captures the first error message from the given PDI event and stores it on the associated {@link RequestData}.
   * <p>
   * An error message is extracted from:
   * <ul>
   *   <li>{@link ErrorEvent} — always treated as an error; the message is read from its {@link LogEntry}</li>
   *   <li>{@link LogEvent} — only when the entry's log level is {@link LogLevel#ERROR}</li>
   * </ul>
   * If the {@link LogEntry#getMessage()} is null, the method falls back to
   * {@link LogEntry#getThrowable()}.getMessage() to capture the root cause.
   * <p>
   * Only the first captured error is kept; subsequent calls for the same request are no-ops once
   * {@link RequestData#getErrorMessage()} is already set.
   *
   * @param message   the incoming PDI event to inspect
   * @param requestId the request UUID used to look up the associated {@link RequestData}
   */
  private void captureErrorMessageIfPresent( PDIEvent message, String requestId ) {
    RequestData requestData = sessionTracker.getRequestData( requestId );
    if ( requestData == null || requestData.getErrorMessage() != null ) {
      return;
    }

    LogEntry logEntry = null;
    if ( message instanceof ErrorEvent<?> errorEvent ) {
      logEntry = errorEvent.getData();
    } else if ( message instanceof LogEvent<?> logEvent ) {
      Object data = logEvent.getData();
      if ( data instanceof LogEntry entry && entry.getLogLogLevel() == LogLevel.ERROR ) {
        logEntry = entry;
      }
    } else {
      return;
    }
    if ( logEntry == null ) {
      return;
    }

    String errorMsg = logEntry.getMessage();
    if ( errorMsg == null && logEntry.getThrowable() != null ) {
      errorMsg = logEntry.getThrowable().getMessage();
    }
    if ( errorMsg != null ) {
      requestData.setErrorMessage( errorMsg );
    }
  }

  private void logClientSessionLost( Session session, PDIEvent message ) {
    if ( !clientLostFirstMessageLogged( session, true ) ) {
      LOG.atInfo().log( MESSAGE_LOADER.get( CLT_SESS_LST_ALL_EVENT_LST ) );
    } else {
      LOG.atDebug().log( MESSAGE_LOADER.get( CLT_SESS_LST_EVENT_LST, message ) );
    }
  }

  private void handleSparkRequestMessage( ExecutionFetchRequest message, Session driverSession )
    throws ConnectException {
    try {
      LOG.atInfo().log( MESSAGE_LOADER.get( RCV_DRV_FTCH_MSG, driverSession.getId() ) );
      ExecutionRequest requestMessage = sessionTracker.fetchRequestMessageByRequestId( message.getRequestId() );
      if ( requestMessage == null ) {
        LOG.atWarn().log( MESSAGE_LOADER.get( RQST_MSG_NOT_FOUND, message.getRequestId() ) );
        return;
      }
      String user = sessionHelper.getUserId( config, requestMessage.getActingPrincipal() );
      setUserID( user, driverSession );
      LOG.atInfo().log( MESSAGE_LOADER.get( FND_TRANSF, requestMessage.getTransformation().getId() ) );
      sessionTracker.addDriverSession( message.getRequestId(), driverSession );
      //let's release the driver session monitor
      Session clientSession = sessionTracker.fetchClientSessionByRequestId( message.getRequestId() );
      if ( clientSession != null ) {
        CountDownLatch countDownLatch = getDriverSessionEstablishedSignal( clientSession );
        if ( countDownLatch != null ) {
          LOG.atInfo().log( MESSAGE_LOADER.get( RLS_DRV_SESS_MNT, driverSession.getId() ) );
          countDownLatch.countDown();
        }
      } else {
        LOG.atWarn().log( MESSAGE_LOADER.get( CLT_SESSION_NOT_FOUND, message.getRequestId() ) );
      }
      driverSession.getBasicRemote().sendObject( requestMessage );
    } catch ( IOException | EncodeException e ) {
      throw new ConnectException( MESSAGE_LOADER.get( UNX_ERR_PRC_DRV_REQ ) );
    }
  }

  private void handleStopMessage( StopMessage message, Session session ) {
    Session clientSession;

    if ( message.getRequestUUID() == null ) {
      //Stop message from the client
      LOG.atInfo().log( MESSAGE_LOADER.get( RCV_STP_MSG_CLT ) );
      //send the stop message to the driver and expect the stop message from the driver
      stopSpark( message, session );
      return;
    }

    //Stop message from the driver
    LOG.atInfo().log( MESSAGE_LOADER.get( RCV_STP_MSG_DRV ) );
    RequestData requestData = sessionTracker.getRequestData( message.getRequestUUID() );
    if ( requestData != null ) {
      requestData.setStopReason( message.getReasonPhrase() );
      if ( message.operationSuccessful() ) {
        requestData.setStopStatus( Status.SUCCESS.name() );
      } else if ( message.operationFailed() ) {
        requestData.setStopStatus( Status.FAILED.name() );
      } else if ( message.sessionWasKilled() ) {
        requestData.setStopStatus( Status.SESSION_KILLED.name() );
      }
    }
    clientSession = requestData != null ? requestData.getClientSession() : null;
    if ( requestData == null || clientSession == null ) {
      LOG.atInfo().log( MESSAGE_LOADER.get( UNB_FWD_STP_MSG ) );
      return;
    }
    clientSession = requestData.getClientSession();
    try {
      synchronized ( clientSession ) {
        if ( clientSession.isOpen() ) {
          clientSession.getBasicRemote().sendObject( message );
          stopAlreadySentToClient( clientSession, true );
        } else {
          LOG.atInfo().log( MESSAGE_LOADER.get( CLT_SESS_CLSD_NO_FWD_STP_MSG ) );
        }
      }
    } catch ( IOException | EncodeException e ) {
      LOG.atInfo().log( MESSAGE_LOADER.get( UNB_FWD_STP_MSG ), e );
      onError( session, e );
    }
  }

  private void handleDriverSessionClosed( DriverSessionClosed message, Session session ) {
    LOG.atInfo().log( MESSAGE_LOADER.get( RCV_DRV_SESS_CLSD, message.getReason() ) );
    sessionTracker.removeDriverSession( message.getUserId(), session.getId() );
  }

  private boolean messageOverDriverSession( Session driverSession, ExecutionRequest message )
    throws ConnectException {
    try {
      sessionTracker.setDriverSession( message.getRequestId(), driverSession );
      driverSession.getBasicRemote().sendObject( message );
      return true;
    } catch ( IOException | EncodeException e ) {
      LOG.atWarn().log( MESSAGE_LOADER.get( UNB_STP_MSG_AFT_ERROR_RUN_SPARK ) );
      onError( driverSession, e );
      throw new ConnectException( e.getMessage() );
    }
  }

  /**
   * Processes an incoming {@link ExecutionRequest} from a PDI client.
   * <p>
   * When no existing driver session can be reused, kicks off a new spark-submit and
   * manages two cancel race-condition windows:
   * <ul>
   *   <li><b>Window A (pre-submit)</b>: cancel arrived after request registration but before
   *       {@code runSpark()} was called — spark-submit is skipped entirely.</li>
   *   <li><b>Window A (post-launch)</b>: cancel arrived during the ~63 ms {@code runSpark()} OS-fork
   *       window — detected immediately after the {@link SparkAppHandle} is stored in
   *       {@link RequestData}; {@link SparkAppHandle#kill()} is called and post-launch setup
   *       is bypassed.</li>
   * </ul>
   * Window B (cancel arriving before Kubernetes pods are scheduled) is handled separately by
   * {@link SparkResourceManagerService#cancelRequest} and
   * {@link com.pentaho.di.engine.spark.daemon.resourcemanager.kubernetes.KubernetesPodStatusListener}.
   *
   * @param message the execution request from the PDI client
   * @param session the WebSocket session associated with this request
   * @throws ConnectException if sending an error stop-message to the client fails
   */
  private void handleRequestMessage( ExecutionRequest message, Session session ) throws ConnectException {
    try {
      LOG.atInfo().log( MESSAGE_LOADER.get( RCV_REQ_MSG ) );
      setRequestUUID( message, session );

      Session driverSession = null;
      if ( message.isToReuseSparkContext() ) {
        //let's see if already exists a driver session for this user
        driverSession = sessionTracker.getDriverSession( config, message.getActingPrincipal() );
      }
      RequestData requestData = sessionTracker.addRequest( config, session, message );
      boolean msgSent = false;
      if ( driverSession != null && driverSession.isOpen() ) {
        synchronized ( driverSession ) {
          if ( driverSession.isOpen() ) {
            //let's use the websocket session to send the transformation and parameters
            msgSent = messageOverDriverSession( driverSession, message );
          }
        }
      }

      if ( !msgSent ) {
        // create new driver session
        setDriverSessionEstablishedSignal( session );

        // Cancel race condition (Window A): cancel arrived after the request was registered
        // but before spark-submit ran. Skip spark-submit entirely. The cancel REST handler
        // already sent SESSION_KILLED to the client, so no duplicate notification is needed here.
        if ( requestData.isCancelRequested() ) {
          LOG.atInfo().log( MESSAGE_LOADER.get( CANCEL_BEFORE_SUBMIT, message.getRequestId() ) );
          return;
        }

        SparkAppHandle sparkAppHandle = runSpark( session, message );
        requestData.setSparkAppHandle( sparkAppHandle );

        // Cancel race condition (Window A, post-launch): cancel arrived during the ~63 ms
        // spark-submit OS-fork window. The handle is now stored so SparkAppHandle's kill method
        // is reachable - abort before starting any post-launch infrastructure. The cancel REST handler
        // already sent SESSION_KILLED to the client, so no duplicate notification is needed here.
        if ( requestData.isCancelRequested() ) {
          LOG.atInfo().log( MESSAGE_LOADER.get( CANCEL_DURING_SUBMIT, message.getRequestId() ) );
          sparkAppHandle.kill();
          return;
        }

        // Delegate resource-manager-specific post-launch setup (e.g. kubernetes pod informer).
        sparkResourceManagerService.postSparkLaunch( requestData, sparkAppHandle, message.getRequestId() );

        startDriverSessionMonitor( session, getDriverSessionEstablishedSignal( session ) );
      }
    } catch ( Exception e ) {
      try {
        // FAILED, not the default SUCCESS: the client must report the run as failed (Pan and Kitchen exit codes)
        session.getBasicRemote().sendObject( new StopMessage( MESSAGE_LOADER.get( ERROR_RUN_SPARK ), Status.FAILED ) );
        stopAlreadySentToClient( session, true );
      } catch ( IOException | EncodeException e1 ) {
        LOG.atInfo().log( MESSAGE_LOADER.get( UNB_STP_MSG_AFT_ERROR_RUN_SPARK ) );
        throw new ConnectException( e.getMessage() );
      }
    }
  }

  /**
   * Kick off the spark application.
   *
   * @param executionRequest ExecutionRequest sent over from Spoon
   * @return SparkAppHandle
   */
  private SparkAppHandle runSpark( Session session, ExecutionRequest executionRequest ) throws ConnectException {
    try {
      logAndRemoveEmptySparkProperties( executionRequest );
      SparkAppHandle sparkAppHandle = launchStrategy.launch( executionRequest );
      logSparkConfsToPDI( executionRequest );

      SparkAppHandle.Listener statusListener = new SparkAppHandle.Listener() {
        Session driverSession = null;

        @Override
        public void stateChanged( SparkAppHandle sparkAppHandle ) {
          SparkAppHandle.State state = sparkAppHandle.getState();
          if ( state.equals( SparkAppHandle.State.KILLED ) ) {
            LOG.atInfo().log( MESSAGE_LOADER.get( SPARK_SESSION_KILLED_MSG ) );
            if ( driverSession != null ) {
              sparkAppHandle.kill();
              closeAllClientSessionsFromDriver( driverSession );
            }
          } else if ( driverSession == null ) {
            // let's get the driverSession
            driverSession = sessionTracker.getDriverSession( session );
          }
        }

        @Override
        public void infoChanged( SparkAppHandle sparkAppHandle ) {
          //Not implemented
        }
      };
      sparkAppHandle.addListener( statusListener );
      return sparkAppHandle;
    } catch ( Exception e ) {
      LOG.atError().log( MESSAGE_LOADER.get( UNX_ERR_RUN_SPARK_JOB ), e );
      throw new ConnectException( MESSAGE_LOADER.get( UNX_ERR_RUN_SPARK_JOB ) );
    }
  }

  private void logAndRemoveEmptySparkProperties( ExecutionRequest executionRequest ) {

    Session s = sessionTracker.fetchClientSessionByRequestId( executionRequest.getRequestId() );
    RemoteSource rs = new RemoteSource(
      executionRequest.getRequestId(),
      ModelType.TRANSFORMATION,
      executionRequest.getRequestId()
    );

    List<String> emptyKeys = new ArrayList<>();

    // Log Empty Values
    executionRequest.getEnvironment().forEach( ( k, v ) -> {
      if ( k.startsWith( "spark." ) && "".equals( v.toString() ) ) {
        LogEntry entry = new LogEntry.LogEntryBuilder()
          .withMessage( MESSAGE_LOADER.get( MSG_GLOBAL_SPARK_SETTING_EMPTY, k ) )
          .withLogLevel( LogLevel.ERROR )
          .withTimestamp( new Date() )
          .build();
        handlePDIEvent( new LogEvent( rs, entry ), s );

        emptyKeys.add( k );
      }
    } );
    // Remove Empty Spark Values from Map as it will cause hard to decrypt error messages
    Iterables.removeIf( executionRequest.getEnvironment().keySet(), Predicates.in( emptyKeys ) );
  }

  private void logSparkConfsToPDI( ExecutionRequest executionRequest ) {
    Session s = sessionTracker.fetchClientSessionByRequestId( executionRequest.getRequestId() );
    RequestData requestData = sessionTracker.getRequestData( executionRequest.getRequestId() );

    Pattern pattern = getRedactionPattern();
    List<String> overrideLog = requestData.getConfigSetterMap().entrySet()
      .stream()
      .map( entry -> {
        boolean isSensitive = pattern != null && pattern.matcher( entry.getKey() ).find();
        return MESSAGE_LOADER.get(
                SPARK_GLOBAL_SETTING_LOG_TEMPLATE,
                entry.getKey(),
                isSensitive ? SENSITIVE_DATA_MASK : entry.getValue().getValue(),
                entry.getValue().getSetter()
        );
      } ).toList();

    RemoteSource rs = new RemoteSource(
      executionRequest.getRequestId(),
      ModelType.TRANSFORMATION,
      executionRequest.getRequestId()
    );

    overrideLog.stream().forEach( log ->
      handlePDIEvent( new LogEvent( rs, new LogEntry.LogEntryBuilder()
        .withMessage( log )
        .withLogLevel( LogLevel.BASIC )
        .withTimestamp( new Date() )
        .build() ), s )
    );
  }

  /**
   * Compiles and returns the redaction {@link Pattern} from the {@code spark.redaction.regex} value
   * read from the runtime Spark properties map on each call.
   * <p>
   * Returns {@code null} if the property is not set or its value is blank.
   * If the value is syntactically invalid as a regex, a warning is logged and {@code null} is returned,
   * meaning no redaction will be applied.
   * <p>
   * Exposed as {@code protected} to allow overriding in tests.
   *
   * @return a case-insensitive {@link Pattern}, or {@code null} if redaction is not configured or the pattern is invalid
   */
  protected Pattern getRedactionPattern() {
    try {
      Map<String, String> props = config.userDefinedSparkProperties();
      String redactionRegex = props.get( SPARK_REGEX_PROP );
      if ( redactionRegex != null && !redactionRegex.isBlank() ) {
        return Pattern.compile( redactionRegex, Pattern.CASE_INSENSITIVE );
      }
    } catch ( java.util.regex.PatternSyntaxException e ) {
      LOG.atWarn().log( MESSAGE_LOADER.get( INVALID_REGEX, e.getMessage() ) );
      return null;
    }
    LOG.atDebug().log( MESSAGE_LOADER.get( NO_REGEX_CONFIGURED ) );
    return null;
  }

  private void closeAllClientSessionsFromDriver( Session driverSession ) {
    List<RequestData> requestsData = sessionTracker.getRequestsData( driverSession );
    for ( RequestData requestData : requestsData ) {
      Session clientSession = requestData.getClientSession();
      if ( clientSession != null && clientSession.isOpen() ) {
        synchronized ( clientSession ) {
          try {
            if ( !stopAlreadySentToClient( clientSession, true ) && clientSession.isOpen() ) {
              clientSession.getBasicRemote()
                .sendObject( new StopMessage( MESSAGE_LOADER.get( SPARK_SESSION_KILLED_MSG ), SESSION_KILLED ) );
            }
          } catch ( IOException | EncodeException e1 ) {
            LOG.atWarn().log( MESSAGE_LOADER.get( UNB_STP_MSG_AFT_SESS_KLD ) );
            onError( clientSession, e1 );
          }
        }
      }
    }
  }

  private void waitForSessionSignal( Session session ) {
    //let's test to see if the driver already established the session
    CountDownLatch driverSessionEstablishedSignal;
    if ( ( driverSessionEstablishedSignal = getDriverSessionEstablishedSignal( session ) ) != null ) {
      // if driver didn't establised the session... wait for it
      LOG.atDebug().log( MESSAGE_LOADER.get( WAIT_DRIVER_2_SEND_STP_MSG, session.getId() ) );
      try {
        driverSessionEstablishedSignal
          .await( ValidatorHelper.getTimeAsMs( config.getDriverSessionTimeout() ), TimeUnit.MILLISECONDS );
      } catch ( InterruptedException e ) {
        LOG.atError().log( MESSAGE_LOADER.get( UNX_ERR_PRC_STP_MSG ), e );
        Thread.currentThread().interrupt();
      }
      LOG.atDebug().log( MESSAGE_LOADER.get( FINISHED_WAIT_DRIVER_2_SEND_STP_MSG, session.getId() ) );
    }
  }

  private void stopSpark( StopMessage message, Session session ) {
    waitForSessionSignal( session );
    //let's see if is already a driver session for this user
    Session driverSession = sessionTracker.getDriverSession( session );
    boolean msgSent = false;
    if ( driverSession != null && driverSession.isOpen() ) {
      synchronized ( driverSession ) {
        if ( driverSession.isOpen() ) {
          //let's use the websocket session to send the transformation and parameters
          String requestId = sessionTracker.getRequestId( session );
          if ( requestId != null ) {
            try {
              driverSession.getBasicRemote().sendObject(
                StopMessage.builder()
                  .reasonPhrase( message.getReasonPhrase() )
                  .safeStop( message.isSafeStop() )
                  .requestUUID( requestId )
                  .build() );
              msgSent = true;
            } catch ( IOException | EncodeException e ) {
              LOG.atWarn().log( MESSAGE_LOADER.get( UNABLE_T_SEND_STOP ) );
              onError( driverSession, e );
            }
          }
        }
      }
    }
    if ( !msgSent ) {
      try {
        // if no driver session then the work is already done.
        session.getBasicRemote().sendObject( new StopMessage( MESSAGE_LOADER.get( EXECUTION_ALREADY_FINISHED ) ) );
        stopAlreadySentToClient( session, true );
      } catch ( IOException | EncodeException e ) {
        LOG.atWarn().log( MESSAGE_LOADER.get( UNB_STP_MSG_AFT_SESS_KLD ) );
        onError( session, e );
      }
    }
  }

  private void startDriverSessionMonitor( Session session, CountDownLatch driverSessionEstablishedSignal ) {
    LOG.atDebug().log( MESSAGE_LOADER.get( ST_DRV_SESS_MNT ) );
    ExecutorService driverSessionMonitor = Executors.newSingleThreadExecutor();
    driverSessionMonitor.submit( () -> {
      try {
        if ( !driverSessionEstablishedSignal
          .await( ValidatorHelper.getTimeAsMs( config.getDriverSessionTimeout() ), TimeUnit.MILLISECONDS ) ) {
          // driver session wasn't established: the run never started, so tell the client it failed (Pan and
          // Kitchen exit with an error instead of reporting success)
          LOG.atWarn().log( MESSAGE_LOADER.get( DRV_STB_TOUT_EXP, config.getDriverSessionTimeout(), session.getId() ) );
          session.getBasicRemote()
            .sendObject( new StopMessage( MESSAGE_LOADER.get( DRIVER_SESSION_TIMEOUT ), Status.FAILED ) );
          stopAlreadySentToClient( session, true );
        } else {
          LOG.atDebug().log( MESSAGE_LOADER.get( DRV_STB_CON_ET, config.getDriverSessionTimeout() ) );
          removeDriverSessionEstablishedSignal( session );
        }
      } catch ( InterruptedException ie ) {
        LOG.atError().log( MESSAGE_LOADER.get( DRV_SESS_TOUT_ERROR ), ie );
        Thread.currentThread().interrupt();
      } catch ( IOException | EncodeException e ) {
        LOG.atError().log( MESSAGE_LOADER.get( DRV_SESS_TOUT_ERROR ), e );
      }
    } );
  }

  private void setRequestUUID( ExecutionRequest message, Session session ) {
    session.getUserProperties().put( REQUEST_UUID, message.getRequestId() );
  }

  private String getRequestUUID( Session session ) {
    return (String) session.getUserProperties().get( REQUEST_UUID );
  }

  private void setUserID( String userId, Session session ) {
    session.getUserProperties().put( USER_ID, userId );
  }

  private String getUserID( Session session ) {
    return (String) session.getUserProperties().get( USER_ID );
  }

}
