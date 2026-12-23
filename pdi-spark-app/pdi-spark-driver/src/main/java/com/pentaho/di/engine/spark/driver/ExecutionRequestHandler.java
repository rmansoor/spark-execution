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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.api.SparkMapFunctionException;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import org.apache.commons.lang3.StringUtils;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import org.pentaho.di.engine.api.Engine;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.ExecutionResult;
import org.pentaho.di.engine.api.events.ErrorEvent;
import org.pentaho.di.engine.api.events.LogEvent;
import org.pentaho.di.engine.api.events.MetricsEvent;
import org.pentaho.di.engine.api.events.PDIEvent;
import org.pentaho.di.engine.api.events.StatusEvent;
import org.pentaho.di.engine.api.model.LogicalModelElement;
import org.pentaho.di.engine.api.model.ModelType;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.api.remote.ExecutionRequest;
import org.pentaho.di.engine.api.remote.RemoteSource;
import org.pentaho.di.engine.api.remote.StopMessage;
import org.pentaho.di.engine.api.reporting.LogEntry;
import org.pentaho.di.engine.api.reporting.LogLevel;
import org.pentaho.di.engine.api.reporting.Metrics;
import org.pentaho.di.engine.api.reporting.Status;
import org.pentaho.di.engine.api.reporting.SubTransCreation;
import org.pentaho.di.engine.model.ActingPrincipal;
import org.pentaho.di.i18n.BaseMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.websocket.EncodeException;
import jakarta.websocket.Session;

import java.io.IOException;
import java.io.Serializable;
import java.security.Principal;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;

import static com.google.common.base.Strings.isNullOrEmpty;
import static java.util.Collections.singletonList;

/**
 * Driver Execution RequestHandler Handler. Handles the execution request sent by the daemon to the driver.
 * Gets the spark engine, the spark execution context and starts the execution.
 * Subscribe the execution events, logs and status sending to the daemon via websocket.
 *
 * @author fcamara
 */
public class ExecutionRequestHandler implements RequestHandler {
  static final String TRANSF_COMPLETE_SUC = "ExecutionRequestHandler.TransformationCompleteSuccessfully";
  static final String TRANSF_FAILED = "ExecutionRequestHandler.ErrorExecuting";
  static final String ANONYMOUS_USER = "ANONYMOUS_USER";
  private static final Class<?> PKG = ExecutionRequestHandler.class;
  private static final Logger LOG = LoggerFactory.getLogger( ExecutionRequestHandler.class );
  //messages
  private static final String FNL_EXEC_REQ = "ExecutionRequestHandler.FinalizingExecution";
  private static final String TRSF_EXEC_ERROR = "ExecutionRequestHandler.TransformationExecutionError";
  private static final String OPERATION_ERROR = "ExecutionRequestHandler.OperationError";
  private static final String LST_DAEMON_SRV_SESS_STP_MSG_LST =
    "ExecutionRequestHandler.DaemonServerSessionMessagesLost";
  private static final String FLD_CLS_SPARK = "ExecutionRequestHandler.ErrorFinalizingExecution";
  private static final String LST_DAEMON_SRV_SESS_EVENT_LST =
    "ExecutionRequestHandler.DaemonServerEventLost";
  private static final String CLOSING_DRIVER_SESSION = "ExecutionRequestHandler.ClosingDriver";
  private static final String EMPTY_STR = "";
  private static final String ERROR_INIT_OPERATIONS = "ExecutionRequestHandler.ErrorInitializingOperations";
  private final ExecutionRequest executionRequest;
  private final SparkContextDriver sparkContextDriver;
  private final Session session;
  private ExecutionContext execContext;
  private String cancelReason = null;
  private boolean finished = false;
  private boolean closeSessionAtEnd; // false - means SparkContextReuse; true - otherwise

  ExecutionRequestHandler( SparkContextDriver sparkContextDriver, Session session,
                           ExecutionRequest executionRequest ) {
    this.sparkContextDriver = sparkContextDriver;
    this.session = session;
    this.executionRequest = executionRequest;
    sparkContextDriver.setUserId( getUserId( executionRequest.getActingPrincipal() ) );
  }

  /**
   * Starts the transformation execution
   * Get the spark engine, the execution context and starts the execution.
   */
  public void execute() {
    closeSessionAtEnd = !sparkContextDriver.isReuseDriverSession();
    final Transformation transformation = executionRequest.getTransformation();
    Engine engine = sparkContextDriver.getEngine();
    execContext = engine.prepare( transformation );

    //Execution SparkEngineContext Setting
    execContext.setLoggingLogLevel( executionRequest.getLoggingLogLevel() );
    execContext.setActingPrincipal( executionRequest.getActingPrincipal() );
    execContext.setParameters( executionRequest.getParameters() );
    execContext.setEnvironment( executionRequest.getEnvironment() );

    try {
      subscribeToEvents( execContext, transformation, session );

      ExecutionResult result = execContext.execute().get();
      finalize( false );
      LOG.info( result.getDataEventReport().toString() );
    } catch ( Throwable e ) {
      finalize( true );
    } finally {
      sparkContextDriver.finishedExecutingRequest( executionRequest.getRequestId() );
      if ( closeSessionAtEnd ) {
        LOG.info( BaseMessages.getString( PKG, CLOSING_DRIVER_SESSION ) );
        sparkContextDriver.unlockShutDown();
      }
    }
  }

  public String getRequestId() {
    return executionRequest.getRequestId();
  }

  public Principal getActingPrincipal() {
    return executionRequest.getActingPrincipal();
  }

  private void subscribeToEvents( ExecutionContext execContext, Transformation transformation,
                                  Session session ) {
    try {
      final List<LogicalModelElement> trans = singletonList( transformation );
      subscribe( execContext, session, Status.class, ModelType.TRANSFORMATION, trans, StatusEvent::new );
      subscribe( execContext, session, LogEntry.class, ModelType.TRANSFORMATION, trans, LogEvent::new );

      List<LogicalModelElement> ops = new ArrayList<>( transformation.getOperations() );
      subscribe( execContext, session, Status.class, ModelType.OPERATION, ops, StatusEvent::new );
      subscribe( execContext, session, LogEntry.class, ModelType.OPERATION, ops, LogEvent::new );
      subscribe( execContext, session, Metrics.class, ModelType.OPERATION, ops, MetricsEvent::new );

      // Subscribe to subtrans creation
      ops.forEach( element ->
        execContext.subscribe( element, SubTransCreation.class, s -> {
          ExecutionContext subTransContext = s.getContext();
          Transformation subTrans = s.getTransformation();
          subTransContext.setLoggingLogLevel( execContext.getLoggingLogLevel() );

          List<LogicalModelElement> subTransOps = new ArrayList<>( subTrans.getOperations() );
          subscribe( subTransContext, session, LogEntry.class, ModelType.TRANSFORMATION, singletonList( subTrans ),
            LogEvent::new );
          // Setting ModelType to TRANSFORMATION on subTransOps so that all logs from subtrans/subjobs get displayed
          // to the client otherwise if OPERATION was used the logs would be filtered out based on the operation ID
          subscribe( subTransContext, session, LogEntry.class, ModelType.TRANSFORMATION, subTransOps, LogEvent::new );
          subscribe( subTransContext, session, Metrics.class, ModelType.OPERATION, subTransOps, MetricsEvent::new );
        } )
      );
    } catch ( Throwable e ) {
      fail( ERROR_INIT_OPERATIONS, e );
      throw e;
    }
  }

  private <T extends Serializable> void subscribe(
    ExecutionContext execContext, Session session, Class<T> eventType, ModelType modelType,
    List<LogicalModelElement> elements, EventFactory<T> eventFactory ) {
    elements.forEach(
      element ->
        execContext.subscribe( element, eventType,
          event -> handleEvent( session, eventType, modelType, eventFactory, element, event ),
          throwable -> handleError( throwable.getMessage(), throwable, modelType ) )
    );
  }

  @VisibleForTesting
  protected <T extends Serializable> void handleEvent( Session session, Class<T> eventType, ModelType modelType,
                                                       EventFactory<T> eventFactory,
                                                       LogicalModelElement element, T event ) {
    if ( session == null || !session.isOpen() ) {
      LOG.info( BaseMessages.getString( PKG, LST_DAEMON_SRV_SESS_EVENT_LST, eventType.getName() ) );
    }
    if ( isErrorLogEntry( eventType, event ) ) {
      LogEntry logEntry = (LogEntry) event;
      Throwable throwable = logEntry.getThrowable();

      // Determine if there is an Exception coming from a Configurable Function (i.e. WriteToLogFunction)
      if ( throwable != null && throwable.getCause() instanceof SparkMapFunctionException ) {
        handleError( logEntry.getMessage(), throwable.getCause(), modelType );
      } else {
        handleError( logEntry.getMessage(), genericException( throwable ), modelType );
      }
      // send error event info to the client if not cancel by user and not transformation error
      if ( cancelReason == null && modelType != ModelType.TRANSFORMATION ) {
        sendEventToDaemon( session, eventType, modelType, eventFactory, element, event );
      }
    } else {
      sendEventToDaemon( session, eventType, modelType, eventFactory, element, event );
    }
  }

  private <T extends Serializable> void sendEventToDaemon( Session session, Class<T> eventType, ModelType modelType,
                                                           EventFactory<T> eventFactory,
                                                           LogicalModelElement element, T event ) {
    try {
      session.getBasicRemote().sendObject(
        eventFactory.apply( new RemoteSource( executionRequest.getRequestId(), modelType, element.getId() ),
          eventType == LogEntry.class ? convertLogEntryToGenericException( (LogEntry) event ) : event ) );
    } catch ( IOException | EncodeException e ) {
      throw new SparkEngineException( e );
    }
  }

  private <T extends Serializable> boolean isErrorLogEntry( T entry, T event ) {
    return entry == LogEntry.class
      && ( (LogEntry) event ).getLogLogLevel() == LogLevel.ERROR;
  }

  @SuppressWarnings( "unchecked" )
  private <T extends Serializable> T convertLogEntryToGenericException( LogEntry logEntry ) {
    if ( logEntry != null && logEntry.getThrowable() != null ) {
      return (T) LogEntry.LogEntryBuilder.aLogEntry()
        .withMessage( logEntry.getMessage() )
        .withLogLevel( logEntry.getLogLogLevel() )
        .withTimestamp( logEntry.getTimestamp() )
        .withExtras( logEntry.getExtras() )
        .withThrowable( genericException( logEntry.getThrowable() ) ).build();
    }
    return (T) logEntry;
  }

  private void handleError( String errorMessage, Throwable throwable, ModelType modelType ) {
    if ( cancelReason != null ) {
      // received stop request just
      // BACKLOG-21778 - suppress the stack trace and log it as a debug message
      LOG.debug(
        BaseMessages.getString( PKG, OPERATION_ERROR, isNullOrEmpty( errorMessage ) ? EMPTY_STR : errorMessage ) );
    } else if ( modelType == ModelType.TRANSFORMATION ) {
      fail( errorMessage, throwable );
    } else if ( throwable instanceof SparkMapFunctionException ) {
      SparkMapFunctionException e = (SparkMapFunctionException) throwable;
      if ( StringUtils.isEmpty( e.getUuid() ) ) {
        fail( e.getMessage(), throwable );
      } else {
        OperationErrorEvent.sendEvent( new JavaSparkContext( SparkSession.builder().getOrCreate().sparkContext() ),
          e.getUuid(), throwable );
      }
    } else {
      LOG.error(
        BaseMessages.getString( PKG, OPERATION_ERROR, isNullOrEmpty( errorMessage ) ? EMPTY_STR : errorMessage ),
        throwable );
    }
  }

  @SuppressWarnings( "unchecked" )
  private void fail( String errorMessage, Throwable throwable ) {
    try {
      LOG.error( BaseMessages.getString( PKG, TRSF_EXEC_ERROR ), throwable );
      if ( session != null && session.isOpen() ) {
        LogEntry logEntry = LogEntry.LogEntryBuilder.aLogEntry()
          .withMessage(
            isNullOrEmpty( errorMessage ) ? ( throwable == null ? EMPTY_STR : throwable.getMessage() ) : errorMessage )
          .withLogLevel( LogLevel.ERROR )
          .withTimestamp( new Date() )
          .withThrowable( genericException( throwable ) )
          .build();

        session.getBasicRemote().sendObject(
          new ErrorEvent( new RemoteSource( executionRequest.getRequestId(), ModelType.TRANSFORMATION, null ),
            logEntry ) );
      } else {
        LOG.info( BaseMessages.getString( PKG, LST_DAEMON_SRV_SESS_EVENT_LST, ErrorEvent.class.getName() ) );
      }
    } catch ( IOException | EncodeException e ) {
      throw new SparkEngineException( e );
    }
  }

  private org.pentaho.di.engine.api.remote.ExecutionException genericException( Throwable throwable ) {
    if ( throwable == null ) {
      return null;
    }
    return ( throwable instanceof org.pentaho.di.engine.api.remote.ExecutionException )
      ? (org.pentaho.di.engine.api.remote.ExecutionException) throwable
      : new org.pentaho.di.engine.api.remote.ExecutionException( throwable );
  }

  private void finalize( boolean error ) {
    LOG.debug( BaseMessages.getString( PKG, FNL_EXEC_REQ ) );
    finished = true;
    try {
      if ( session != null && session.isOpen() ) {
        String closeReason =
          error ? ( cancelReason != null ? cancelReason : BaseMessages.getString( PKG, TRANSF_FAILED ) )
            : BaseMessages.getString( PKG, TRANSF_COMPLETE_SUC );
        StopMessage.Status status = error ? StopMessage.Status.FAILED : StopMessage.Status.SUCCESS;
        StopMessage stopMessage = new StopMessage( executionRequest.getRequestId(), closeReason, status );
        session.getBasicRemote().sendObject( stopMessage );
      } else {
        LOG.error( BaseMessages.getString( PKG, LST_DAEMON_SRV_SESS_STP_MSG_LST ) );
      }
    } catch ( Exception e ) {
      LOG.warn( BaseMessages.getString( PKG, FLD_CLS_SPARK ), e );
    }
  }

  private String getUserId( Principal actingPrincipal ) {
    String userId = ANONYMOUS_USER;
    if ( !sparkContextDriver.isDisableProxyUser() ) {
      if ( actingPrincipal != null && !ActingPrincipal.ANONYMOUS.equals( actingPrincipal ) && !Strings
        .isNullOrEmpty( actingPrincipal.getName() ) ) {
        userId = actingPrincipal.getName();
      }
    }
    return userId;
  }

  public void setCancelReason( String cancelReason ) {
    this.cancelReason = cancelReason;
  }

  public ExecutionContext getExecutionContext() {
    return execContext;
  }

  public boolean isFinished() {
    return finished;
  }

  @FunctionalInterface interface EventFactory<T extends Serializable> {
    PDIEvent apply( RemoteSource a, T t );
  }
}
