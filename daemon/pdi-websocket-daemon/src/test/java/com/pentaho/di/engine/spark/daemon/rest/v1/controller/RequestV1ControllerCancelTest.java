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

package com.pentaho.di.engine.spark.daemon.rest.v1.controller;

import com.pentaho.di.engine.spark.daemon.resourcemanager.service.CancelRequestException;
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.NoResourcesToCancelException;
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.SparkResourceManagerService;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.CancelV1Response;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.RequestInfo;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.SparkAppInfo;
import com.pentaho.di.engine.spark.daemon.session.RequestData;
import com.pentaho.di.engine.spark.daemon.session.SessionTracker;
import com.pentaho.di.engine.spark.daemon.session.SessionTrackerHistory;
import jakarta.websocket.RemoteEndpoint;
import jakarta.websocket.Session;
import org.apache.spark.launcher.SparkAppHandle;
import org.junit.Rule;
import org.junit.Test;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnit;
import org.mockito.junit.MockitoRule;
import org.mockito.quality.Strictness;

import java.util.Map;
import java.io.IOException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for the cancel logic in {@link RequestV1Controller}.
 *
 * @author Hoth Team
 */
public class RequestV1ControllerCancelTest {

  @Rule
  public MockitoRule mockitoRule = MockitoJUnit.rule().strictness( Strictness.LENIENT );

  private static final String REQUEST_UUID = "ff035d09-472b-4f7d-8cdf-916899d8d7d0";
  private static final String APP_ID = "application_1758641641747_0001";
  private static final Map<String, String> YARN_CONFIG = Map.of( "spark.master", "yarn" );
  private static final Map<String, String> LOCAL_CONFIG = Map.of( "spark.master", "local[*]" );

  @InjectMocks
  private RequestV1Controller requestV1Controller;

  @Mock
  private SessionTracker sessionTracker;

  @Mock
  private SessionTrackerHistory sessionTrackerHistory;

  @Mock
  private SparkResourceManagerService sparkResourceManagerService;

  @Mock
  private RequestData requestData;

  @Mock
  private SparkAppHandle sparkAppHandle;

  @Mock
  private Session clientSession;

  @Mock
  private RemoteEndpoint.Basic basicRemote;

  @Mock
  private RequestInfo historicalRequestInfo;

  @Mock
  private SparkAppInfo sparkAppInfo;

  // ---------------------------------------------------------------------------
  // Active path (job is in SessionTracker)
  // ---------------------------------------------------------------------------

  @Test
  public void cancelRequest_activePath_success() throws Exception {
    when( sessionTracker.getRequestData( REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.markCancelRequested() ).thenReturn( true );
    when( requestData.getSparkAppHandle() ).thenReturn( sparkAppHandle );
    when( requestData.getSparkConfig() ).thenReturn( YARN_CONFIG );
    when( sparkAppHandle.getAppId() ).thenReturn( APP_ID );
    when( sparkAppHandle.getState() ).thenReturn( SparkAppHandle.State.RUNNING );
    when( requestData.getClientSession() ).thenReturn( clientSession );
    when( clientSession.isOpen() ).thenReturn( false );

    CancelV1Response response = requestV1Controller.cancelRequest( REQUEST_UUID );

    assertTrue( response.isSuccess() );
    assertEquals( CancelV1Response.StatusType.SUCCESS, response.getStatusType() );
    assertEquals( REQUEST_UUID, response.getRequestUUID() );
    verify( sparkResourceManagerService ).cancelRequest( REQUEST_UUID, APP_ID, sparkAppHandle );
  }

  @Test
  public void cancelRequest_activePath_notifiesOpenClientSession() throws Exception {
    when( sessionTracker.getRequestData( REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.markCancelRequested() ).thenReturn( true );
    when( requestData.getSparkAppHandle() ).thenReturn( sparkAppHandle );
    when( requestData.getSparkConfig() ).thenReturn( LOCAL_CONFIG );
    when( sparkAppHandle.getAppId() ).thenReturn( null );
    when( sparkAppHandle.getState() ).thenReturn( SparkAppHandle.State.RUNNING );
    when( requestData.getClientSession() ).thenReturn( clientSession );
    when( clientSession.isOpen() ).thenReturn( true );
    when( clientSession.getBasicRemote() ).thenReturn( basicRemote );

    requestV1Controller.cancelRequest( REQUEST_UUID );

    verify( basicRemote ).sendObject( org.mockito.ArgumentMatchers.any() );
  }

  @Test
  public void cancelRequest_activePath_terminalState_returnsAlreadyTerminal() throws Exception {
    when( sessionTracker.getRequestData( REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.markCancelRequested() ).thenReturn( true );
    when( requestData.getSparkAppHandle() ).thenReturn( sparkAppHandle );
    when( requestData.getSparkConfig() ).thenReturn( YARN_CONFIG );
    when( sparkAppHandle.getAppId() ).thenReturn( APP_ID );
    when( sparkAppHandle.getState() ).thenReturn( SparkAppHandle.State.FINISHED );

    CancelV1Response response = requestV1Controller.cancelRequest( REQUEST_UUID );

    assertFalse( response.isSuccess() );
    assertEquals( CancelV1Response.StatusType.ALREADY_TERMINAL, response.getStatusType() );
    verify( sparkResourceManagerService, never() )
      .cancelRequest( org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
        org.mockito.ArgumentMatchers.any() );
  }

  @Test
  public void cancelRequest_activePath_cancelThrows_returnsError() throws Exception {
    when( sessionTracker.getRequestData( REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.markCancelRequested() ).thenReturn( true );
    when( requestData.getSparkAppHandle() ).thenReturn( sparkAppHandle );
    when( requestData.getSparkConfig() ).thenReturn( YARN_CONFIG );
    when( sparkAppHandle.getAppId() ).thenReturn( APP_ID );
    when( sparkAppHandle.getState() ).thenReturn( SparkAppHandle.State.RUNNING );
    when( requestData.getClientSession() ).thenReturn( null );
    doThrow( new CancelRequestException( "YARN connection refused" ) )
      .when( sparkResourceManagerService ).cancelRequest( REQUEST_UUID, APP_ID, sparkAppHandle );

    CancelV1Response response = requestV1Controller.cancelRequest( REQUEST_UUID );

    assertFalse( response.isSuccess() );
    assertEquals( CancelV1Response.StatusType.ERROR, response.getStatusType() );
  }

  // ---------------------------------------------------------------------------
  // History path (orphaned job — client already disconnected)
  // ---------------------------------------------------------------------------

  @Test
  public void cancelRequest_historyPath_podCleanup_returnsAlreadyTerminal() throws Exception {
    // Orphaned job in history with non-terminal state (e.g. RUNNING from pod watcher).
    // Even if straggler K8s pods are found and deleted by cancelRequest, the history path
    // always returns ALREADY_TERMINAL — the job is already done (WebSocket closed).
    SparkAppInfo infoWithRunningState = new SparkAppInfo();
    infoWithRunningState.setState( SparkAppHandle.State.RUNNING );
    SparkAppInfo.State runningState = infoWithRunningState.getState();

    when( sessionTracker.getRequestData( REQUEST_UUID ) ).thenReturn( null );
    when( sessionTrackerHistory.getRequestFromHistory( REQUEST_UUID ) ).thenReturn( historicalRequestInfo );
    when( historicalRequestInfo.getSparkApp() ).thenReturn( sparkAppInfo );
    when( sparkAppInfo.getAppId() ).thenReturn( APP_ID );
    when( sparkAppInfo.getState() ).thenReturn( runningState );
    when( historicalRequestInfo.getSparkConfig() ).thenReturn( YARN_CONFIG );

    CancelV1Response response = requestV1Controller.cancelRequest( REQUEST_UUID );

    assertFalse( response.isSuccess() );
    assertEquals( CancelV1Response.StatusType.ALREADY_TERMINAL, response.getStatusType() );
    // cancelRequest is still called to clean up straggler pods (e.g. K8s executors)
    verify( sparkResourceManagerService ).cancelRequest( REQUEST_UUID, APP_ID, null );
  }

  @Test
  public void cancelRequest_historyPath_terminalState_returnsAlreadyTerminal() throws Exception {
    SparkAppInfo infoWithState = new SparkAppInfo();
    infoWithState.setState( SparkAppHandle.State.FINISHED );
    SparkAppInfo.State finishedState = infoWithState.getState();

    when( sessionTracker.getRequestData( REQUEST_UUID ) ).thenReturn( null );
    when( sessionTrackerHistory.getRequestFromHistory( REQUEST_UUID ) ).thenReturn( historicalRequestInfo );
    when( historicalRequestInfo.getSparkApp() ).thenReturn( sparkAppInfo );
    when( sparkAppInfo.getAppId() ).thenReturn( APP_ID );
    when( sparkAppInfo.getState() ).thenReturn( finishedState );
    when( historicalRequestInfo.getSparkConfig() ).thenReturn( YARN_CONFIG );

    CancelV1Response response = requestV1Controller.cancelRequest( REQUEST_UUID );

    assertFalse( response.isSuccess() );
    assertEquals( CancelV1Response.StatusType.ALREADY_TERMINAL, response.getStatusType() );
    verify( sparkResourceManagerService, never() )
      .cancelRequest( org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
        org.mockito.ArgumentMatchers.any() );
  }

  // ---------------------------------------------------------------------------
  // Not-found path
  // ---------------------------------------------------------------------------

  @Test
  public void cancelRequest_notFound_returnsNotFound() {
    when( sessionTracker.getRequestData( REQUEST_UUID ) ).thenReturn( null );
    when( sessionTrackerHistory.getRequestFromHistory( REQUEST_UUID ) ).thenReturn( null );

    CancelV1Response response = requestV1Controller.cancelRequest( REQUEST_UUID );

    assertFalse( response.isSuccess() );
    assertEquals( CancelV1Response.StatusType.NOT_FOUND, response.getStatusType() );
    assertEquals( REQUEST_UUID, response.getRequestUUID() );
  }

  // ---------------------------------------------------------------------------
  // Fix 1: active-path idempotency — atomic markCancelRequested() guard (Scenario 5 K8s)
  // ---------------------------------------------------------------------------

  @Test
  public void cancelRequest_activePath_alreadyCancelRequested_returnsAlreadyTerminal() throws Exception {
    // On K8s, SparkAppHandle.getState() is unreliable (SPARK-27426). A second cancel call while
    // the RequestData is still in the active tracker (WebSocket close is async) must not succeed.
    // markCancelRequested() returns false when compareAndSet fails (already set).
    when( sessionTracker.getRequestData( REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.markCancelRequested() ).thenReturn( false );
    when( requestData.getSparkConfig() ).thenReturn( YARN_CONFIG );

    CancelV1Response response = requestV1Controller.cancelRequest( REQUEST_UUID );

    assertFalse( response.isSuccess() );
    assertEquals( CancelV1Response.StatusType.ALREADY_TERMINAL, response.getStatusType() );
    verify( sparkResourceManagerService, never() )
      .cancelRequest( org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
        org.mockito.ArgumentMatchers.any() );
  }

  // ---------------------------------------------------------------------------
  // Fix 3: NoResourcesToCancelException handling (K8s Scenario 5)
  // ---------------------------------------------------------------------------

  @Test
  public void cancelRequest_historyPath_noResourcesToCancelException_returnsAlreadyTerminal() throws Exception {
    // K8s history path: no pods exist (already cancelled) — must return ALREADY_TERMINAL, not ERROR.
    // This covers Scenario 5 second cancel where historicalState is RUNNING (non-final) due to
    // pod-watcher/WebSocket-close race, but the actual pods are already gone.
    SparkAppInfo infoWithRunningState = new SparkAppInfo();
    infoWithRunningState.setState( SparkAppHandle.State.RUNNING );
    SparkAppInfo.State runningState = infoWithRunningState.getState();

    when( sessionTracker.getRequestData( REQUEST_UUID ) ).thenReturn( null );
    when( sessionTrackerHistory.getRequestFromHistory( REQUEST_UUID ) ).thenReturn( historicalRequestInfo );
    when( historicalRequestInfo.getSparkApp() ).thenReturn( sparkAppInfo );
    when( sparkAppInfo.getAppId() ).thenReturn( null );
    when( sparkAppInfo.getState() ).thenReturn( runningState );
    when( historicalRequestInfo.getSparkConfig() ).thenReturn( YARN_CONFIG );
    doThrow( new NoResourcesToCancelException( "No pods found" ) )
      .when( sparkResourceManagerService ).cancelRequest( REQUEST_UUID, null, null );

    CancelV1Response response = requestV1Controller.cancelRequest( REQUEST_UUID );

    assertFalse( response.isSuccess() );
    assertEquals( CancelV1Response.StatusType.ALREADY_TERMINAL, response.getStatusType() );
  }

  @Test
  public void cancelRequest_activePath_noResourcesToCancelException_returnsSuccess() throws Exception {
    // K8s active path: no pods yet (pre-pod race), but pendingCancels handles it.
    // Must return SUCCESS (cancel was submitted) not ERROR or ALREADY_TERMINAL.
    when( sessionTracker.getRequestData( REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.markCancelRequested() ).thenReturn( true );
    when( requestData.getSparkAppHandle() ).thenReturn( sparkAppHandle );
    when( requestData.getSparkConfig() ).thenReturn( YARN_CONFIG );
    when( sparkAppHandle.getAppId() ).thenReturn( null );
    when( sparkAppHandle.getState() ).thenReturn( SparkAppHandle.State.RUNNING );
    when( requestData.getClientSession() ).thenReturn( null );
    doThrow( new NoResourcesToCancelException( "No pods found yet" ) )
      .when( sparkResourceManagerService ).cancelRequest( REQUEST_UUID, null, sparkAppHandle );

    CancelV1Response response = requestV1Controller.cancelRequest( REQUEST_UUID );

    assertTrue( response.isSuccess() );
    assertEquals( CancelV1Response.StatusType.SUCCESS, response.getStatusType() );
  }

  // ---------------------------------------------------------------------------
  // Pre-submit cancel (handle == null && appId == null)
  // ---------------------------------------------------------------------------

  @Test
  public void cancelRequest_activePath_preSubmitCancel_noSession_returnsSuccess() throws Exception {
    // spark-submit has not fired yet — handle and appId are both null.
    // Return SUCCESS without calling the resource manager.
    when( sessionTracker.getRequestData( REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.markCancelRequested() ).thenReturn( true );
    when( requestData.getSparkAppHandle() ).thenReturn( null );
    when( requestData.getSparkConfig() ).thenReturn( YARN_CONFIG );
    when( requestData.getClientSession() ).thenReturn( null );

    CancelV1Response response = requestV1Controller.cancelRequest( REQUEST_UUID );

    assertTrue( response.isSuccess() );
    assertEquals( CancelV1Response.StatusType.SUCCESS, response.getStatusType() );
    verify( sparkResourceManagerService, never() )
      .cancelRequest( org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
        org.mockito.ArgumentMatchers.any() );
  }

  @Test
  public void cancelRequest_activePath_preSubmitCancel_notifiesOpenSession() throws Exception {
    // Pre-submit cancel with an open client WebSocket — must send StopMessage.
    when( sessionTracker.getRequestData( REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.markCancelRequested() ).thenReturn( true );
    when( requestData.getSparkAppHandle() ).thenReturn( null );
    when( requestData.getSparkConfig() ).thenReturn( LOCAL_CONFIG );
    when( requestData.getClientSession() ).thenReturn( clientSession );
    when( clientSession.isOpen() ).thenReturn( true );
    when( clientSession.getBasicRemote() ).thenReturn( basicRemote );

    CancelV1Response response = requestV1Controller.cancelRequest( REQUEST_UUID );

    assertTrue( response.isSuccess() );
    verify( basicRemote ).sendObject( org.mockito.ArgumentMatchers.any() );
  }

  @Test
  public void cancelRequest_activePath_preSubmitCancel_sessionNotifyThrows_stillSucceeds() throws Exception {
    // Pre-submit cancel: sendObject() throws — exception must be swallowed, cancel still succeeds.
    when( sessionTracker.getRequestData( REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.markCancelRequested() ).thenReturn( true );
    when( requestData.getSparkAppHandle() ).thenReturn( null );
    when( requestData.getSparkConfig() ).thenReturn( LOCAL_CONFIG );
    when( requestData.getClientSession() ).thenReturn( clientSession );
    when( clientSession.isOpen() ).thenReturn( true );
    when( clientSession.getBasicRemote() ).thenReturn( basicRemote );
    org.mockito.Mockito.doThrow( new IOException( "WebSocket send failed" ) )
      .when( basicRemote ).sendObject( org.mockito.ArgumentMatchers.any() );

    CancelV1Response response = requestV1Controller.cancelRequest( REQUEST_UUID );

    assertTrue( response.isSuccess() );
    assertEquals( CancelV1Response.StatusType.SUCCESS, response.getStatusType() );
  }

  // ---------------------------------------------------------------------------
  // Session notification exception in active cancel path
  // ---------------------------------------------------------------------------

  @Test
  public void cancelRequest_activePath_sessionNotifyThrows_stillSucceeds() throws Exception {
    // sendObject() throws — exception must be swallowed; cancel still succeeds.
    when( sessionTracker.getRequestData( REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.markCancelRequested() ).thenReturn( true );
    when( requestData.getSparkAppHandle() ).thenReturn( sparkAppHandle );
    when( requestData.getSparkConfig() ).thenReturn( YARN_CONFIG );
    when( sparkAppHandle.getAppId() ).thenReturn( APP_ID );
    when( sparkAppHandle.getState() ).thenReturn( SparkAppHandle.State.RUNNING );
    when( requestData.getClientSession() ).thenReturn( clientSession );
    when( clientSession.isOpen() ).thenReturn( true );
    when( clientSession.getBasicRemote() ).thenReturn( basicRemote );
    org.mockito.Mockito.doThrow( new IOException( "WebSocket send failed" ) )
      .when( basicRemote ).sendObject( org.mockito.ArgumentMatchers.any() );

    CancelV1Response response = requestV1Controller.cancelRequest( REQUEST_UUID );

    assertTrue( response.isSuccess() );
    assertEquals( CancelV1Response.StatusType.SUCCESS, response.getStatusType() );
  }

  // ---------------------------------------------------------------------------
  // History path — null sparkApp
  // ---------------------------------------------------------------------------

  @Test
  public void cancelRequest_historyPath_nullSparkApp_returnsAlreadyTerminal() throws Exception {
    // sparkApp == null means both appId and historicalState are null.
    // null historicalState in history is treated as ALREADY_TERMINAL (K8s pod-phase race).
    when( sessionTracker.getRequestData( REQUEST_UUID ) ).thenReturn( null );
    when( sessionTrackerHistory.getRequestFromHistory( REQUEST_UUID ) ).thenReturn( historicalRequestInfo );
    when( historicalRequestInfo.getSparkApp() ).thenReturn( null );
    when( historicalRequestInfo.getSparkConfig() ).thenReturn( YARN_CONFIG );

    CancelV1Response response = requestV1Controller.cancelRequest( REQUEST_UUID );

    assertFalse( response.isSuccess() );
    assertEquals( CancelV1Response.StatusType.ALREADY_TERMINAL, response.getStatusType() );
    verify( sparkResourceManagerService, never() )
      .cancelRequest( org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
        org.mockito.ArgumentMatchers.any() );
  }

  @Test
  public void cancelRequest_historyPath_cancelRequestException_returnsAlreadyTerminal() throws Exception {
    // Best-effort pod cleanup throws CancelRequestException. The job is already done (WebSocket
    // closed), so the history path must swallow the error and return ALREADY_TERMINAL.
    SparkAppInfo infoWithRunningState = new SparkAppInfo();
    infoWithRunningState.setState( SparkAppHandle.State.RUNNING );
    SparkAppInfo.State runningState = infoWithRunningState.getState();

    when( sessionTracker.getRequestData( REQUEST_UUID ) ).thenReturn( null );
    when( sessionTrackerHistory.getRequestFromHistory( REQUEST_UUID ) ).thenReturn( historicalRequestInfo );
    when( historicalRequestInfo.getSparkApp() ).thenReturn( sparkAppInfo );
    when( sparkAppInfo.getAppId() ).thenReturn( APP_ID );
    when( sparkAppInfo.getState() ).thenReturn( runningState );
    when( historicalRequestInfo.getSparkConfig() ).thenReturn( YARN_CONFIG );
    doThrow( new CancelRequestException( "YARN connection refused" ) )
      .when( sparkResourceManagerService ).cancelRequest( REQUEST_UUID, APP_ID, null );

    CancelV1Response response = requestV1Controller.cancelRequest( REQUEST_UUID );

    assertFalse( response.isSuccess() );
    assertEquals( CancelV1Response.StatusType.ALREADY_TERMINAL, response.getStatusType() );
  }

  @Test
  public void cancelRequest_historyPath_nullSparkConfig_returnsAlreadyTerminal() throws Exception {
    // null sparkConfig should resolve rmType as null gracefully (not throw NPE).
    when( sessionTracker.getRequestData( REQUEST_UUID ) ).thenReturn( null );
    when( sessionTrackerHistory.getRequestFromHistory( REQUEST_UUID ) ).thenReturn( historicalRequestInfo );
    when( historicalRequestInfo.getSparkApp() ).thenReturn( null );
    when( historicalRequestInfo.getSparkConfig() ).thenReturn( null );

    CancelV1Response response = requestV1Controller.cancelRequest( REQUEST_UUID );

    assertFalse( response.isSuccess() );
    assertEquals( CancelV1Response.StatusType.ALREADY_TERMINAL, response.getStatusType() );
  }
}
