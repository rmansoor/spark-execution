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

package com.pentaho.di.engine.spark.trans.websocket.handler;

import com.pentaho.di.engine.spark.trans.websocket.TransWebSocketEngineAdapter;
import com.pentaho.di.engine.spark.trans.websocket.exception.MessageEventHandlerExecutionException;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.remote.Message;
import org.pentaho.di.engine.api.remote.StopMessage;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

public class StopMessageEventHandler implements MessageEventHandler {
  private static final String TRANSFORMATION_STOP = "TRANSFORMATION_STOP_TRANS_WEBSOCK";
  private transient LogChannelInterface log;
  private transient CountDownLatch transFinishedSignal;
  private transient TransWebSocketEngineAdapter transAdapter;

  private AtomicInteger errors;
  private boolean cancelling;

  public StopMessageEventHandler( LogChannelInterface log,
                                  AtomicInteger errors,
                                  CountDownLatch transFinishedSignal,
                                  TransWebSocketEngineAdapter transAdapter,
                                  boolean cancelling ) {
    this.log = log;
    this.errors = errors;
    this.transFinishedSignal = transFinishedSignal;
    this.transAdapter = transAdapter;
    this.cancelling = cancelling;
  }

  @Override
  public void execute( Message message ) throws MessageEventHandlerExecutionException {
    StopMessage stopMessage = (StopMessage) message;

    if ( stopMessage.operationFailed() ) {
      log.logError( "Could not verify termination status: " + stopMessage.getReasonPhrase() );
      log.logError( "Please check with cluster administrator." );
      // count it, so a run that failed outside any step (for example Spark could not start) is not reported as a
      // success by Pan and Kitchen
      errors.incrementAndGet();
    } else if ( stopMessage.sessionWasKilled() ) {
      log.logError( "Finalizing execution: " + stopMessage.getReasonPhrase() );
      errors.incrementAndGet();
    } else {
      log.logBasic( "Finalizing execution: " + stopMessage.getReasonPhrase() );
    }

    if ( !cancelling ) {
      transAdapter.finishProcess( false );
    }
    try {
      transAdapter.getDaemonEndpoint().close( stopMessage.getReasonPhrase() );
    } catch ( KettleException e ) {
      log.logError( "Error finalizing", e );
    }

    //let's shutdown the session monitor thread
    transAdapter.closeSessionMonitor();
    // Signal for the the waitUntilFinished blocker...
    transFinishedSignal.countDown();
  }

  @Override
  public String getIdentifier() {
    return TRANSFORMATION_STOP;
  }
}
