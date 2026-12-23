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
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.remote.StopMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.websocket.EncodeException;
import jakarta.websocket.Session;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

import static org.pentaho.di.i18n.BaseMessages.getString;

/**
 * Handles the Stop Message sent by the daemon to the driver.
 * Look for the related execution request and call the stop method.
 *
 * @author fcamara
 */
public class StopMessageRequestHandler implements RequestHandler {
  static final String TRANSF_NOT_FOUND = "StopMessageRequestHandler.TransformationNotFound";
  static final String STOP_WASN_T_SUCCESSFUL = "StopMessageRequestHandler.StopWasntSuccessful";
  static final int CANCEL_MAX_ATTEMPS = 5;
  static final String SUFFIX = "_STOP";
  private static final String ERROR_MSG_RET = "StopMessageRequestHandler.ErrorSendingStopResultBack";
  private static final String CANCEL_ATTEMPT = "StopMessageRequestHandler.AttemptStopResult";
  private static final String SUCCESS = "StopMessageRequestHandler.Successfully";
  private static final String FAILED = "StopMessageRequestHandler.Unsuccessfully";
  private static final String CANCEL_INTERRUPTED = "StopMessageRequestHandler.InterruptedWhileCancelExecution";
  private static final int SLEEP_TIME_MS = 2000;
  private static Class<?> PKG = StopMessageRequestHandler.class;
  private static final Logger LOG = LoggerFactory.getLogger( PKG );
  private final boolean safeStop;

  // stop request ID
  private String requestUUID;
  private SparkContextDriver sparkContextDriver;
  private Session session;
  private String reasonPhrase;
  //tranformation execution ID
  private String executionrequestUUID;


  StopMessageRequestHandler( SparkContextDriver sparkContextDriver, Session session,
                             StopMessage stopMessage ) {
    this.requestUUID = stopMessage.getRequestUUID() + SUFFIX;
    this.sparkContextDriver = sparkContextDriver;
    this.session = session;
    this.reasonPhrase = stopMessage.getReasonPhrase();
    this.executionrequestUUID = stopMessage.getRequestUUID();
    this.safeStop = stopMessage.isSafeStop();
  }

  public String getRequestId() {
    return requestUUID;
  }

  /**
   * Executes the stop request
   */
  public void execute() {
    //let's look for the ExecutionRequestHandler responsible for the request execution
    try {
      boolean success = false;
      ExecutionRequestHandler requestHandler =
        (ExecutionRequestHandler) sparkContextDriver.getRequestHandler( executionrequestUUID );
      if ( requestHandler != null ) {
        success = stopExecution( requestHandler );
      }
      if ( !success ) {
        // if no executionRequestHandler is because is already finished
        // if executionRequestHandler exist then Stop wasn't successful
        // let's send back an message with this result
        if ( session != null && session.isOpen() ) {
          session.getBasicRemote().sendObject(
            new StopMessage( executionrequestUUID,
              requestHandler != null ? getString( PKG, STOP_WASN_T_SUCCESSFUL )
                : getString( PKG, TRANSF_NOT_FOUND ), StopMessage.Status.FAILED ) );
        }
      }
    } catch ( IOException | EncodeException e ) {
      LOG.error( getString( PKG, ERROR_MSG_RET ), e );
    } finally {
      sparkContextDriver.finishedExecutingRequest( requestUUID );
    }
  }

  /**
   * This is "best effort" to stop the transformation execution.
   * Some of the spark tasks may not be interruptible (see SPARK-18761).
   * We will try to cancel the spark jobs if not we send back STOP message indicating that
   * wasn't successful
   *
   * @param requestHandler handler responsible for the request execution
   */
  private boolean stopExecution( ExecutionRequestHandler requestHandler ) {
    requestHandler.setCancelReason( reasonPhrase );
    for ( int attempts = 0; attempts < CANCEL_MAX_ATTEMPS && !requestHandler.isFinished(); attempts++ ) {
      invokeStop( requestHandler.getExecutionContext() );
      checkFinished( requestHandler );
    }
    LOG.info( getString( PKG, CANCEL_ATTEMPT,
      requestHandler.isFinished() ? getString( PKG, SUCCESS ) : getString( PKG, FAILED ) ) );
    return requestHandler.isFinished();
  }

  private void invokeStop( ExecutionContext execContext ) {
    if ( execContext == null ) {
      // context not set yet
      return;
    }
    if ( safeStop ) {
      execContext.safeStopTransformation();
    } else {
      execContext.stopTransformation();
    }
  }

  private void checkFinished( ExecutionRequestHandler requestHandler ) {
    if ( !requestHandler.isFinished() ) {
      try {
        TimeUnit.MILLISECONDS.sleep( SLEEP_TIME_MS );
      } catch ( InterruptedException e ) {
        LOG.error( getString( PKG, CANCEL_INTERRUPTED ), e );
        throw new SparkEngineException( e );
      }
    }
  }


}
