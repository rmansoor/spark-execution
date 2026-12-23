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

import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.remote.StopMessage;
import org.pentaho.di.i18n.BaseMessages;

import jakarta.websocket.EncodeException;
import jakarta.websocket.RemoteEndpoint;
import jakarta.websocket.Session;

import java.io.IOException;

import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for StopMessageRequestHandler.
 *
 * @author fcamara
 */
@RunWith( MockitoJUnitRunner.class )
public class StopMessageRequestHandlerTest {
  private static final String REASON = "Stop reason";
  private static final String REQUEST_UUID = "requestUUIDToSTOP";
  private static Class<?> PKG = StopMessageRequestHandlerTest.class;
  @Mock private SparkContextDriver sparkContextDriver;
  @Mock private Session session;
  @Mock private RemoteEndpoint.Basic basic;
  @Mock private StopMessage stopMessage;
  @Mock private ExecutionRequestHandler executionRequestHandler;
  @Mock private ExecutionContext executionContext;
  @Captor private ArgumentCaptor<StopMessage> events;

  @Before
  public void setUp() {
    // set stop message
    when( stopMessage.getReasonPhrase() ).thenReturn( REASON );
    when( stopMessage.getRequestUUID() ).thenReturn( REQUEST_UUID );

    when( sparkContextDriver.getRequestHandler( REQUEST_UUID ) ).thenReturn( executionRequestHandler );
    when( executionRequestHandler.getExecutionContext() ).thenReturn( executionContext );
    when( session.getBasicRemote() ).thenReturn( basic );
  }

  @Test
  public void testStopOperationID() {
    StopMessageRequestHandler stopHandler = new StopMessageRequestHandler( sparkContextDriver, session, stopMessage );
    assertTrue( ( REQUEST_UUID + StopMessageRequestHandler.SUFFIX ).equals( stopHandler.getRequestId() ) );
  }

  @Test( timeout = 15000 )
  // the client is blocked waiting for the stop return
  // this timeout is to call attention if the stop process taking too long
  // 15 seconds max time
  public void stopFailInterruptibleSparkJobs() throws IOException, EncodeException {
    StopMessageRequestHandler stopHandler = new StopMessageRequestHandler( sparkContextDriver, session, stopMessage );

    when( executionRequestHandler.isFinished() ).thenReturn( false );
    when( session.isOpen() ).thenReturn( true );

    stopHandler.execute();

    verify( executionRequestHandler, times( 1 ) ).setCancelReason( REASON );
    verify( executionContext, times( StopMessageRequestHandler.CANCEL_MAX_ATTEMPS ) ).stopTransformation();
    verify( basic ).sendObject( events.capture() );

    events.getAllValues().forEach(
      stopMessage -> assertTrue(
        BaseMessages
          .getString( PKG, StopMessageRequestHandler.STOP_WASN_T_SUCCESSFUL ).equals( stopMessage.getReasonPhrase() )
          && REQUEST_UUID
          .equals( ( stopMessage.getRequestUUID() ) ) ) );
    // should run always the SparkContextDriver.finishedExecutingRequest method in the end
    verify( sparkContextDriver ).finishedExecutingRequest( REQUEST_UUID + StopMessageRequestHandler.SUFFIX );
  }

  @Test( timeout = 15000 )
  // the client is blocked waiting for the stop return
  // this timeout is to call attention if the stop process taking too long
  // 15 seconds max time
  public void stopWithSucces() throws IOException, EncodeException {
    StopMessageRequestHandler stopHandler = new StopMessageRequestHandler( sparkContextDriver, session, stopMessage );

    when( executionRequestHandler.isFinished() ).thenReturn( false ).thenReturn( true ).thenReturn( true );

    stopHandler.execute();

    verify( executionRequestHandler, times( 1 ) ).setCancelReason( REASON );
    verify( executionContext, times( 1 ) ).stopTransformation();
    verify( session, times( 0 ) ).isOpen();
    verify( basic, times( 0 ) ).sendObject( any() );
    // should run always the SparkContextDriver.finishedExecutingRequest method in the end
    verify( sparkContextDriver ).finishedExecutingRequest( REQUEST_UUID + StopMessageRequestHandler.SUFFIX );
  }

  @Test( timeout = 15000 )
  // the client is blocked waiting for the stop return
  // this timeout is to call attention if the stop process taking too long
  // 15 seconds max time
  public void sessionClosed() throws IOException, EncodeException {
    StopMessageRequestHandler stopHandler = new StopMessageRequestHandler( sparkContextDriver, session, stopMessage );

    when( executionRequestHandler.isFinished() ).thenReturn( false );
    when( session.isOpen() ).thenReturn( false );

    stopHandler.execute();

    verify( executionRequestHandler, times( 1 ) ).setCancelReason( REASON );
    verify( executionContext, times( StopMessageRequestHandler.CANCEL_MAX_ATTEMPS ) ).stopTransformation();
    verify( session ).isOpen();
    verify( basic, times( 0 ) ).sendObject( any() );
    // should run always the SparkContextDriver.finishedExecutingRequest method in the end
    verify( sparkContextDriver ).finishedExecutingRequest( REQUEST_UUID + StopMessageRequestHandler.SUFFIX );
  }

  @Test( timeout = 15000 )
  // the client is blocked waiting for the stop return
  // this timeout is to call attention if the stop process taking too long
  // 15 seconds max time
  public void sessionNull() throws IOException, EncodeException {
    StopMessageRequestHandler stopHandler = new StopMessageRequestHandler( sparkContextDriver, null, stopMessage );

    when( executionRequestHandler.isFinished() ).thenReturn( false );

    stopHandler.execute();

    verify( executionRequestHandler, times( 1 ) ).setCancelReason( REASON );
    verify( executionContext, times( StopMessageRequestHandler.CANCEL_MAX_ATTEMPS ) ).stopTransformation();
    verify( session, times( 0 ) ).isOpen();
    verify( basic, times( 0 ) ).sendObject( any() );
    // should run always the SparkContextDriver.finishedExecutingRequest method in the end
    verify( sparkContextDriver ).finishedExecutingRequest( REQUEST_UUID + StopMessageRequestHandler.SUFFIX );
  }

  @Test( timeout = 15000 )
  // the client is blocked waiting for the stop return
  // this timeout is to call attention if the stop process taking too long
  // 15 seconds max time
  public void noExecutionRequestFound() throws IOException, EncodeException {
    StopMessageRequestHandler stopHandler = new StopMessageRequestHandler( sparkContextDriver, session, stopMessage );

    when( sparkContextDriver.getRequestHandler( REQUEST_UUID ) ).thenReturn( null );
    when( session.isOpen() ).thenReturn( true );

    stopHandler.execute();

    verify( session ).isOpen();
    verify( basic ).sendObject( events.capture() );

    events.getAllValues().forEach(
      stopMessage -> assertTrue(
        BaseMessages.getString( PKG, StopMessageRequestHandler.TRANSF_NOT_FOUND )
          .equals( stopMessage.getReasonPhrase() ) && REQUEST_UUID
          .equals( ( stopMessage.getRequestUUID() ) ) ) );
    // should run always the SparkContextDriver.finishedExecutingRequest method in the end
    verify( sparkContextDriver ).finishedExecutingRequest( REQUEST_UUID + StopMessageRequestHandler.SUFFIX );
  }

  @Test( timeout = 15000, expected = RuntimeException.class )
  // the client is blocked waiting for the stop return
  // this timeout is to call attention if the stop process taking too long
  // 15 seconds max time
  public void stopThrowsException() {
    StopMessageRequestHandler stopHandler = new StopMessageRequestHandler( sparkContextDriver, session, stopMessage );

    lenient().when( executionRequestHandler.isFinished() ).thenReturn( false ).thenThrow( new InterruptedException() );

    stopHandler.execute();

    // should run always the SparkContextDriver.finishedExecutingRequest method in the end
    verify( sparkContextDriver ).finishedExecutingRequest( REQUEST_UUID + StopMessageRequestHandler.SUFFIX );
  }

  @Test( timeout = 15000 )
  // the client is blocked waiting for the stop return
  // this timeout is to call attention if the stop process taking too long
  // 15 seconds max time
  public void executionThrowsException() throws IOException, EncodeException {
    StopMessageRequestHandler stopHandler = new StopMessageRequestHandler( sparkContextDriver, session, stopMessage );

    when( executionRequestHandler.isFinished() ).thenReturn( false );
    when( session.isOpen() ).thenReturn( true );
    doThrow( new IOException() ).when( basic ).sendObject( any() );

    stopHandler.execute();

    verify( executionRequestHandler, times( 1 ) ).setCancelReason( REASON );
    verify( executionContext, times( StopMessageRequestHandler.CANCEL_MAX_ATTEMPS ) ).stopTransformation();

    events.getAllValues().forEach(
      stopMessage -> assertTrue(
        BaseMessages.getString( PKG, StopMessageRequestHandler.STOP_WASN_T_SUCCESSFUL )
          .equals( stopMessage.getReasonPhrase() ) && REQUEST_UUID
          .equals( ( stopMessage.getRequestUUID() ) ) ) );
    // should run always the SparkContextDriver.finishedExecutingRequest method in the end
    verify( sparkContextDriver ).finishedExecutingRequest( REQUEST_UUID + StopMessageRequestHandler.SUFFIX );
  }

}
