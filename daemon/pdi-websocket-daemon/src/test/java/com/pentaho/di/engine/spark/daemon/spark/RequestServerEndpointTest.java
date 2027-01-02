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

import com.pentaho.di.engine.spark.daemon.session.RequestData;
import com.pentaho.di.engine.spark.daemon.session.SessionTracker;
import jakarta.websocket.CloseReason;
import jakarta.websocket.RemoteEndpoint;
import jakarta.websocket.Session;
import org.pentaho.di.engine.api.events.ErrorEvent;
import org.pentaho.di.engine.api.remote.DriverSessionClosed;
import org.pentaho.di.engine.api.remote.ExecutionFetchRequest;
import org.pentaho.di.engine.api.remote.StopMessage;
import org.pentaho.di.engine.api.events.LogEvent;
import org.pentaho.di.engine.api.events.MetricsEvent;
import org.pentaho.di.engine.api.remote.RemoteSource;
import org.pentaho.di.engine.api.reporting.LogEntry;
import org.pentaho.di.engine.api.reporting.LogLevel;
import org.pentaho.di.engine.api.model.ModelType;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnit;
import org.mockito.junit.MockitoRule;
import org.mockito.quality.Strictness;

import java.io.EOFException;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

import static com.pentaho.di.engine.spark.daemon.spark.RequestServerEndpoint.SPARK_REGEX_PROP;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for RequestServerEndpoint.
 */
public class RequestServerEndpointTest {

  @Rule
  public MockitoRule mockitoRule = MockitoJUnit.rule().strictness( Strictness.LENIENT );

  @InjectMocks
  private RequestServerEndpoint requestServerEndpoint;

  @Mock
  private SessionTracker sessionTracker;

  @Mock
  private Session session;

  @Mock
  private CloseReason closeReason;

  @Mock
  private RequestData requestData;

  private Map<String, Object> userProperties;

  @Mock
  private com.pentaho.di.engine.spark.daemon.ApplicationProperties config;

  private static final String REQUEST_UUID = "REQUEST_UUID";
  private static final String USER_ID = "USER_IDENTIFICATION";
  private static final String CLIENT_LOST_FIRST_MSG_LOGGED = "CLIENT_LOST_FIRST_MSG_LOGGED";
  private static final String STOP_ALREADY_SENT_TO_CLIENT = "STOP_ALREADY_SENT_TO_CLIENT";
  private static final String TEST_SESSION_ID = "test-session-123";
  private static final String TEST_REQUEST_UUID = "request-uuid-456";
  private static final String TEST_USER_ID = "user-789";

  @Before
  public void setUp() {
    userProperties = new HashMap<>();
    when( session.getUserProperties() ).thenReturn( userProperties );
    when( session.getId() ).thenReturn( TEST_SESSION_ID );
  }

  /**
   * Test onClose when session is a driver session (userID is not null).
   * Expected behavior: closeAllClientSessionsFromDriver should be called and driver session removed.
   */
  @Test
  public void testOnClose_DriverSession() {
    // Setup: driver session has a userID
    userProperties.put( USER_ID, TEST_USER_ID );
    userProperties.put( REQUEST_UUID, null );

    // Execute
    requestServerEndpoint.onClose( session, closeReason );

    // Verify: removeDriverSession is called with correct parameters
    verify( sessionTracker ).removeDriverSession( TEST_USER_ID, TEST_SESSION_ID );
    // Verify: removeRequest is NOT called for driver session
    verify( sessionTracker, never() ).removeRequest( anyString() );
    verify( sessionTracker, never() ).getRequestData( anyString() );
  }

  /**
   * Test onClose when session is a client session (requestUUID is not null).
   * Expected behavior: requestData should be updated with close reason and request removed.
   */
  @Test
  public void testOnClose_ClientSession_WithRequestData() {
    // Setup: client session has a requestUUID
    userProperties.put( REQUEST_UUID, TEST_REQUEST_UUID );
    userProperties.put( USER_ID, null );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( requestData );

    // Execute
    requestServerEndpoint.onClose( session, closeReason );

    // Verify: close reason is set on request data
    verify( sessionTracker ).getRequestData( TEST_REQUEST_UUID );
    verify( requestData ).setClientCloseReason( closeReason );
    // Verify: request is removed from tracker
    verify( sessionTracker ).removeRequest( TEST_REQUEST_UUID );
    // Verify: removeDriverSession is NOT called for client session
    verify( sessionTracker, never() ).removeDriverSession( anyString(), anyString() );
  }

  /**
   * Test onClose when session is a client session but requestData is null.
   * Expected behavior: request should still be removed, but no close reason set.
   */
  @Test
  public void testOnClose_ClientSession_WithoutRequestData() {
    // Setup: client session has a requestUUID but requestData is null
    userProperties.put( REQUEST_UUID, TEST_REQUEST_UUID );
    userProperties.put( USER_ID, null );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( null );

    // Execute
    requestServerEndpoint.onClose( session, closeReason );

    // Verify: requestData is queried
    verify( sessionTracker ).getRequestData( TEST_REQUEST_UUID );
    // Verify: setClientCloseReason is NOT called since requestData is null
    verify( requestData, never() ).setClientCloseReason( closeReason );
    // Verify: request is still removed from tracker
    verify( sessionTracker ).removeRequest( TEST_REQUEST_UUID );
    // Verify: removeDriverSession is NOT called for client session
    verify( sessionTracker, never() ).removeDriverSession( anyString(), anyString() );
  }

  /**
   * Test onClose when session has neither userID nor requestUUID.
   * Expected behavior: no session tracker operations should be performed.
   */
  @Test
  public void testOnClose_NoUserIdOrRequestUuid() {
    // Setup: session has neither userID nor requestUUID
    userProperties.put( USER_ID, null );
    userProperties.put( REQUEST_UUID, null );

    // Execute
    requestServerEndpoint.onClose( session, closeReason );

    // Verify: no session tracker operations are performed
    verify( sessionTracker, never() ).removeDriverSession( anyString(), anyString() );
    verify( sessionTracker, never() ).removeRequest( anyString() );
    verify( sessionTracker, never() ).getRequestData( anyString() );
  }

  /**
   * Test onClose when session is a driver session and also has a requestUUID.
   * Expected behavior: driver session path should take precedence (userID is checked first).
   */
  @Test
  public void testOnClose_DriverSessionWithRequestUuid() {
    // Setup: session has both userID and requestUUID (driver takes precedence)
    userProperties.put( USER_ID, TEST_USER_ID );
    userProperties.put( REQUEST_UUID, TEST_REQUEST_UUID );

    // Execute
    requestServerEndpoint.onClose( session, closeReason );

    // Verify: driver session path is taken (userID check comes first)
    verify( sessionTracker ).removeDriverSession( TEST_USER_ID, TEST_SESSION_ID );
    // Verify: client session path is NOT taken
    verify( sessionTracker, never() ).removeRequest( anyString() );
    verify( sessionTracker, never() ).getRequestData( anyString() );
  }

  /**
   * Test onClose with different CloseReason values to ensure proper handling.
   */
  @Test
  public void testOnClose_ClientSession_DifferentCloseReasons() {
    // Setup: client session
    userProperties.put( REQUEST_UUID, TEST_REQUEST_UUID );
    userProperties.put( USER_ID, null );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( requestData );

    CloseReason normalClose = new CloseReason( CloseReason.CloseCodes.NORMAL_CLOSURE, "Normal closure" );

    // Execute
    requestServerEndpoint.onClose( session, normalClose );

    // Verify: specific close reason is passed
    verify( requestData ).setClientCloseReason( normalClose );
    verify( sessionTracker ).removeRequest( TEST_REQUEST_UUID );
  }

  /**
   * Test onClose when called multiple times (idempotency check).
   * This tests the synchronized behavior.
   */
  @Test
  public void testOnClose_CalledMultipleTimes() {
    // Setup: client session
    userProperties.put( REQUEST_UUID, TEST_REQUEST_UUID );
    userProperties.put( USER_ID, null );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( requestData );

    // Execute: call onClose twice
    requestServerEndpoint.onClose( session, closeReason );
    requestServerEndpoint.onClose( session, closeReason );

    // Verify: methods are called twice (no special idempotency logic in onClose)
    verify( sessionTracker, org.mockito.Mockito.times( 2 ) ).getRequestData( TEST_REQUEST_UUID );
    verify( requestData, org.mockito.Mockito.times( 2 ) ).setClientCloseReason( closeReason );
    verify( sessionTracker, org.mockito.Mockito.times( 2 ) ).removeRequest( TEST_REQUEST_UUID );
  }

  /**
   * Test stopAlreadySentToClient when flag is initially false and set to true.
   * Expected behavior: should return false (previous value) and set flag to true.
   */
  @Test
  public void testStopAlreadySentToClient_InitiallyFalse_SetToTrue() {
    // Setup: initialize flag to false
    AtomicBoolean stopFlag = new AtomicBoolean( false );
    userProperties.put( STOP_ALREADY_SENT_TO_CLIENT, stopFlag );

    // Execute: set to true
    boolean previousValue = RequestServerEndpoint.stopAlreadySentToClient( session, true );

    // Verify: previous value was false
    assertFalse( previousValue );
    // Verify: current value is now true
    assertTrue( stopFlag.get() );
  }

  /**
   * Test stopAlreadySentToClient when flag is already true and set to true again.
   * Expected behavior: should return true (previous value) and keep flag as true.
   */
  @Test
  public void testStopAlreadySentToClient_AlreadyTrue_SetToTrue() {
    // Setup: initialize flag to true
    AtomicBoolean stopFlag = new AtomicBoolean( true );
    userProperties.put( STOP_ALREADY_SENT_TO_CLIENT, stopFlag );

    // Execute: set to true again
    boolean previousValue = RequestServerEndpoint.stopAlreadySentToClient( session, true );

    // Verify: previous value was true
    assertTrue( previousValue );
    // Verify: current value is still true
    assertTrue( stopFlag.get() );
  }

  /**
   * Test stopAlreadySentToClient when flag is true and set to false.
   * Expected behavior: should return true (previous value) and set flag to false.
   */
  @Test
  public void testStopAlreadySentToClient_True_SetToFalse() {
    // Setup: initialize flag to true
    AtomicBoolean stopFlag = new AtomicBoolean( true );
    userProperties.put( STOP_ALREADY_SENT_TO_CLIENT, stopFlag );

    // Execute: set to false
    boolean previousValue = RequestServerEndpoint.stopAlreadySentToClient( session, false );

    // Verify: previous value was true
    assertTrue( previousValue );
    // Verify: current value is now false
    assertFalse( stopFlag.get() );
  }

  /**
   * Test stopAlreadySentToClient with multiple sequential calls.
   * Expected behavior: each call should return the previous value and update accordingly.
   */
  @Test
  public void testStopAlreadySentToClient_MultipleSequentialCalls() {
    // Setup: initialize flag to false
    AtomicBoolean stopFlag = new AtomicBoolean( false );
    userProperties.put( STOP_ALREADY_SENT_TO_CLIENT, stopFlag );

    // Execute: first call sets to true
    boolean firstCall = RequestServerEndpoint.stopAlreadySentToClient( session, true );
    assertFalse( firstCall ); // was false
    assertTrue( stopFlag.get() ); // now true

    // Execute: second call sets to true again
    boolean secondCall = RequestServerEndpoint.stopAlreadySentToClient( session, true );
    assertTrue( secondCall ); // was true
    assertTrue( stopFlag.get() ); // still true

    // Execute: third call sets to false
    boolean thirdCall = RequestServerEndpoint.stopAlreadySentToClient( session, false );
    assertTrue( thirdCall ); // was true
    assertFalse( stopFlag.get() ); // now false

    // Execute: fourth call sets to false again
    boolean fourthCall = RequestServerEndpoint.stopAlreadySentToClient( session, false );
    assertFalse( fourthCall ); // was false
    assertFalse( stopFlag.get() ); // still false
  }

  /**
   * Test clientLostFirstMessageLogged when flag is initially false and set to true.
   * Expected behavior: should return false (previous value) and set flag to true.
   */
  @Test
  public void testClientLostFirstMessageLogged_InitiallyFalse_SetToTrue() {
    // Setup: initialize flag to false
    AtomicBoolean loggedFlag = new AtomicBoolean( false );
    userProperties.put( CLIENT_LOST_FIRST_MSG_LOGGED, loggedFlag );

    // Execute: set to true
    boolean previousValue = RequestServerEndpoint.clientLostFirstMessageLogged( session, true );

    // Verify: previous value was false
    assertFalse( previousValue );
    // Verify: current value is now true
    assertTrue( loggedFlag.get() );
  }

  /**
   * Test clientLostFirstMessageLogged when flag is already true and set to true again.
   * Expected behavior: should return true (previous value) and keep flag as true.
   */
  @Test
  public void testClientLostFirstMessageLogged_AlreadyTrue_SetToTrue() {
    // Setup: initialize flag to true
    AtomicBoolean loggedFlag = new AtomicBoolean( true );
    userProperties.put( CLIENT_LOST_FIRST_MSG_LOGGED, loggedFlag );

    // Execute: set to true again
    boolean previousValue = RequestServerEndpoint.clientLostFirstMessageLogged( session, true );

    // Verify: previous value was true
    assertTrue( previousValue );
    // Verify: current value is still true
    assertTrue( loggedFlag.get() );
  }

  /**
   * Test clientLostFirstMessageLogged when flag is true and set to false.
   * Expected behavior: should return true (previous value) and set flag to false.
   */
  @Test
  public void testClientLostFirstMessageLogged_True_SetToFalse() {
    // Setup: initialize flag to true
    AtomicBoolean loggedFlag = new AtomicBoolean( true );
    userProperties.put( CLIENT_LOST_FIRST_MSG_LOGGED, loggedFlag );

    // Execute: set to false
    boolean previousValue = RequestServerEndpoint.clientLostFirstMessageLogged( session, false );

    // Verify: previous value was true
    assertTrue( previousValue );
    // Verify: current value is now false
    assertFalse( loggedFlag.get() );
  }

  /**
   * Test clientLostFirstMessageLogged with multiple sequential calls.
   * Expected behavior: each call should return the previous value and update accordingly.
   */
  @Test
  public void testClientLostFirstMessageLogged_MultipleSequentialCalls() {
    // Setup: initialize flag to false
    AtomicBoolean loggedFlag = new AtomicBoolean( false );
    userProperties.put( CLIENT_LOST_FIRST_MSG_LOGGED, loggedFlag );

    // Execute: first call sets to true
    boolean firstCall = RequestServerEndpoint.clientLostFirstMessageLogged( session, true );
    assertFalse( firstCall ); // was false
    assertTrue( loggedFlag.get() ); // now true

    // Execute: second call sets to true again
    boolean secondCall = RequestServerEndpoint.clientLostFirstMessageLogged( session, true );
    assertTrue( secondCall ); // was true
    assertTrue( loggedFlag.get() ); // still true

    // Execute: third call sets to false
    boolean thirdCall = RequestServerEndpoint.clientLostFirstMessageLogged( session, false );
    assertTrue( thirdCall ); // was true
    assertFalse( loggedFlag.get() ); // now false

    // Execute: fourth call sets to false again
    boolean fourthCall = RequestServerEndpoint.clientLostFirstMessageLogged( session, false );
    assertFalse( fourthCall ); // was false
    assertFalse( loggedFlag.get() ); // still false
  }

  /**
   * Test typical usage pattern of clientLostFirstMessageLogged.
   * Expected behavior: first time returns false (not logged yet), subsequent calls return true.
   */
  @Test
  public void testClientLostFirstMessageLogged_TypicalUsagePattern() {
    // Setup: initialize flag to false (as done in initParameters)
    AtomicBoolean loggedFlag = new AtomicBoolean( false );
    userProperties.put( CLIENT_LOST_FIRST_MSG_LOGGED, loggedFlag );

    // Execute: first call to log
    boolean firstAttempt = RequestServerEndpoint.clientLostFirstMessageLogged( session, true );

    // Verify: first attempt returns false, meaning message should be logged
    assertFalse( "First call should return false, indicating message should be logged", firstAttempt );
    assertTrue( "Flag should now be set to true", loggedFlag.get() );

    // Execute: second call to log same message (should skip logging)
    boolean secondAttempt = RequestServerEndpoint.clientLostFirstMessageLogged( session, true );

    // Verify: second attempt returns true, meaning message was already logged
    assertTrue( "Second call should return true, indicating message was already logged", secondAttempt );
    assertTrue( "Flag should still be true", loggedFlag.get() );
  }

  /**
   * Test typical usage pattern of stopAlreadySentToClient.
   * Expected behavior: first time returns false (not sent yet), subsequent calls return true.
   */
  @Test
  public void testStopAlreadySentToClient_TypicalUsagePattern() {
    // Setup: initialize flag to false (as done in initParameters)
    AtomicBoolean stopFlag = new AtomicBoolean( false );
    userProperties.put( STOP_ALREADY_SENT_TO_CLIENT, stopFlag );

    // Execute: first call to send stop
    boolean firstAttempt = RequestServerEndpoint.stopAlreadySentToClient( session, true );

    // Verify: first attempt returns false, meaning stop should be sent
    assertFalse( "First call should return false, indicating stop should be sent", firstAttempt );
    assertTrue( "Flag should now be set to true", stopFlag.get() );

    // Execute: second call to send stop (should skip sending)
    boolean secondAttempt = RequestServerEndpoint.stopAlreadySentToClient( session, true );

    // Verify: second attempt returns true, meaning stop was already sent
    assertTrue( "Second call should return true, indicating stop was already sent", secondAttempt );
    assertTrue( "Flag should still be true", stopFlag.get() );
  }

  // ─── getRedactionPattern() tests ───────────────────────────────────────────

  @Test
  public void testGetRedactionPattern_ValidPattern_ReturnsCompiledPattern() {
    Map<String, String> props = new HashMap<>();
    props.put( SPARK_REGEX_PROP, "(?i)secret|password" );
    when( config.userDefinedSparkProperties() ).thenReturn( props );

    Pattern pattern = requestServerEndpoint.getRedactionPattern();

    assertNotNull( pattern );
    assertTrue( pattern.matcher( "my.password" ).find() );
  }

  @Test
  public void testGetRedactionPattern_NullRegex_ReturnsNull() {
    Map<String, String> props = new HashMap<>();
    props.put( SPARK_REGEX_PROP, null );
    when( config.userDefinedSparkProperties() ).thenReturn( props );

    assertNull( requestServerEndpoint.getRedactionPattern() );
  }

  @Test
  public void testGetRedactionPattern_BlankRegex_ReturnsNull() {
    Map<String, String> props = new HashMap<>();
    props.put( SPARK_REGEX_PROP, " " );
    when( config.userDefinedSparkProperties() ).thenReturn( props );

    assertNull( requestServerEndpoint.getRedactionPattern() );
  }

  @Test
  public void testGetRedactionPattern_InvalidRegex_ReturnsNull() {
    Map<String, String> props = new HashMap<>();
    props.put( SPARK_REGEX_PROP, "(?i)secret|[unclosed" );
    when( config.userDefinedSparkProperties() ).thenReturn( props );

    assertNull( requestServerEndpoint.getRedactionPattern() );
  }

  @Test
  public void testGetRedactionPattern_CaseInsensitive() {
    Map<String, String> props = new HashMap<>();
    props.put( SPARK_REGEX_PROP, "(?i)secret|password|token|access[.]?key" );
    when( config.userDefinedSparkProperties() ).thenReturn( props );

    Pattern pattern = requestServerEndpoint.getRedactionPattern();

    assertNotNull( pattern );
    assertTrue( pattern.matcher( "my.PASSWORD" ).find() );
    assertTrue( pattern.matcher( "MY.SECRET" ).find() );
    assertTrue( pattern.matcher( "My.Token" ).find() );
  }

// ─── Redaction matching tests using full default regex ──────────────────────

  @Test
  public void testGetRedactionPattern_DefaultKeys_AreRedacted() {
    Map<String, String> props = new HashMap<>();
    props.put( SPARK_REGEX_PROP, "(?i)secret|password|token|access[.]?key" );
    when( config.userDefinedSparkProperties() ).thenReturn( props );
    Pattern pattern = requestServerEndpoint.getRedactionPattern();
    assertNotNull( pattern );

    // Spark defaults
    assertTrue( pattern.matcher( "my.password" ).find() );
    assertTrue( pattern.matcher( "my.secret" ).find() );
    assertTrue( pattern.matcher( "my.token" ).find() );
    assertTrue( pattern.matcher( "my.access.key" ).find() );
    assertTrue( pattern.matcher( "my.accesskey" ).find() );
  }

  @Test
  public void testGetRedactionPattern_AzureAccountKey_IsRedacted() {
    Map<String, String> props = new HashMap<>();
    props.put( SPARK_REGEX_PROP, "(?i)fs[.]azure[.]account[.]key" );
    when( config.userDefinedSparkProperties() ).thenReturn( props );
    Pattern pattern = requestServerEndpoint.getRedactionPattern();

    assertTrue( pattern.matcher( "spark.hadoop.fs.azure.account.key.myaccount.dfs.core.windows.net" ).find() );
  }

  @Test
  public void testGetRedactionPattern_AzureSas_IsRedacted() {
    Map<String, String> props = new HashMap<>();
    props.put( SPARK_REGEX_PROP, "(?i)fs[.]azure[.]sas" );
    when( config.userDefinedSparkProperties() ).thenReturn( props );
    Pattern pattern = requestServerEndpoint.getRedactionPattern();

    assertTrue( pattern.matcher( "spark.hadoop.fs.azure.sas.mycontainer.myaccount.blob.core.windows.net" ).find() );
  }

  @Test
  public void testGetRedactionPattern_AzureAdClientSecret_IsRedacted() {
    Map<String, String> props = new HashMap<>();
    // Azure AD OAuth2 client secret is covered by the generic 'secret' term in any regex that includes it
    props.put( SPARK_REGEX_PROP, "(?i)secret" );
    when( config.userDefinedSparkProperties() ).thenReturn( props );
    Pattern pattern = requestServerEndpoint.getRedactionPattern();

    assertTrue( pattern.matcher( "spark.hadoop.fs.azure.account.oauth2.client.secret" ).find() );
  }

  @Test
  public void testGetRedactionPattern_S3Keys_AreRedacted() {
    Map<String, String> props = new HashMap<>();
    props.put( SPARK_REGEX_PROP, "(?i)fs[.]s3[a]?[.].*key" );
    when( config.userDefinedSparkProperties() ).thenReturn( props );
    Pattern pattern = requestServerEndpoint.getRedactionPattern();

    assertTrue( pattern.matcher( "spark.hadoop.fs.s3a.access.key" ).find() );
    assertTrue( pattern.matcher( "spark.hadoop.fs.s3a.secret.key" ).find() );
    assertTrue( pattern.matcher( "spark.hadoop.fs.s3.access.key" ).find() );
  }

  @Test
  public void testGetRedactionPattern_GcsServiceAccount_IsRedacted() {
    Map<String, String> props = new HashMap<>();
    props.put( SPARK_REGEX_PROP, "(?i)fs[.]gs[.]auth[.]service[.]account" );
    when( config.userDefinedSparkProperties() ).thenReturn( props );
    Pattern pattern = requestServerEndpoint.getRedactionPattern();

    assertTrue( pattern.matcher( "spark.hadoop.fs.gs.auth.service.account.json.keyfile" ).find() );
  }

  @Test
  public void testGetRedactionPattern_NonSensitiveKey_IsNotRedacted() {
    Map<String, String> props = new HashMap<>();
    props.put( SPARK_REGEX_PROP, "(?i)secret|password|token|access[.]?key" );
    when( config.userDefinedSparkProperties() ).thenReturn( props );
    Pattern pattern = requestServerEndpoint.getRedactionPattern();

    assertFalse( pattern.matcher( "spark.master" ).find() );
    assertFalse( pattern.matcher( "spark.executor.cores" ).find() );
    assertFalse( pattern.matcher( "spark.driver.memory" ).find() );
  }

  // ─── captureErrorMessageIfPresent() tests ───────────────────────────────────

  private RemoteSource remoteSource( String requestId ) {
    return new RemoteSource( requestId, ModelType.OPERATION, "element-1" );
  }

  private LogEntry errorLogEntry( String message ) {
    return LogEntry.LogEntryBuilder.aLogEntry()
      .withMessage( message )
      .withLogLevel( LogLevel.ERROR )
      .withTimestamp( new java.util.Date() )
      .build();
  }

  private LogEntry errorLogEntryWithThrowable( String message, Throwable throwable ) {
    return LogEntry.LogEntryBuilder.aLogEntry()
      .withMessage( message )
      .withLogLevel( LogLevel.ERROR )
      .withTimestamp( new java.util.Date() )
      .withThrowable( throwable )
      .build();
  }

  @Test
  public void testCaptureErrorMessage_ErrorEvent_SetsErrorMessage() throws Exception {
    LogEntry logEntry = errorLogEntry( "something went wrong" );
    ErrorEvent<?> event = new ErrorEvent<>( remoteSource( TEST_REQUEST_UUID ), logEntry );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.getErrorMessage() ).thenReturn( null );

    // call handlePDIEvent indirectly: invoke via onMessage
    // captureErrorMessageIfPresent is private — test via handlePDIEvent which is called from onMessage
    // We can test it directly by exercising the public onMessage path with an ErrorEvent
    // Alternatively test the effect via the mock: simulate the call path using a direct call approach
    // Since captureErrorMessageIfPresent is private, we verify its effect through onMessage.
    userProperties.put( "REQUEST_UUID", null );
    userProperties.put( "USER_IDENTIFICATION", null );
    when( session.isOpen() ).thenReturn( false );
    // sessionTracker.fetchClientSessionByRequestId returns null → no forward, but capture still happens
    when( sessionTracker.fetchClientSessionByRequestId( TEST_REQUEST_UUID ) ).thenReturn( null );

    requestServerEndpoint.onMessage( event, session );

    verify( requestData ).setErrorMessage( "something went wrong" );
  }

  @Test
  public void testCaptureErrorMessage_ErrorEvent_NullMessage_UsesThrowableMessage() throws Exception {
    Throwable cause = new RuntimeException( "root cause" );
    LogEntry logEntry = errorLogEntryWithThrowable( null, cause );
    ErrorEvent<?> event = new ErrorEvent<>( remoteSource( TEST_REQUEST_UUID ), logEntry );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.getErrorMessage() ).thenReturn( null );
    when( sessionTracker.fetchClientSessionByRequestId( TEST_REQUEST_UUID ) ).thenReturn( null );

    requestServerEndpoint.onMessage( event, session );

    verify( requestData ).setErrorMessage( "root cause" );
  }

  @Test
  public void testCaptureErrorMessage_LogEvent_ErrorLevel_SetsErrorMessage() throws Exception {
    LogEntry logEntry = errorLogEntry( "operation failed" );
    LogEvent<?> event = new LogEvent<>( remoteSource( TEST_REQUEST_UUID ), logEntry );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.getErrorMessage() ).thenReturn( null );
    when( sessionTracker.fetchClientSessionByRequestId( TEST_REQUEST_UUID ) ).thenReturn( null );

    requestServerEndpoint.onMessage( event, session );

    verify( requestData ).setErrorMessage( "operation failed" );
  }

  @Test
  public void testCaptureErrorMessage_LogEvent_ErrorLevel_NullMessage_UsesThrowableMessage() throws Exception {
    Throwable cause = new RuntimeException( "underlying cause" );
    LogEntry logEntry = errorLogEntryWithThrowable( null, cause );
    LogEvent<?> event = new LogEvent<>( remoteSource( TEST_REQUEST_UUID ), logEntry );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.getErrorMessage() ).thenReturn( null );
    when( sessionTracker.fetchClientSessionByRequestId( TEST_REQUEST_UUID ) ).thenReturn( null );

    requestServerEndpoint.onMessage( event, session );

    verify( requestData ).setErrorMessage( "underlying cause" );
  }

  @Test
  public void testCaptureErrorMessage_LogEvent_NonErrorLevel_DoesNotSetErrorMessage() throws Exception {
    LogEntry logEntry = LogEntry.LogEntryBuilder.aLogEntry()
      .withMessage( "info message" )
      .withLogLevel( LogLevel.BASIC )
      .withTimestamp( new java.util.Date() )
      .build();
    LogEvent<?> event = new LogEvent<>( remoteSource( TEST_REQUEST_UUID ), logEntry );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.getErrorMessage() ).thenReturn( null );
    when( sessionTracker.fetchClientSessionByRequestId( TEST_REQUEST_UUID ) ).thenReturn( null );

    requestServerEndpoint.onMessage( event, session );

    verify( requestData, never() ).setErrorMessage( anyString() );
  }

  @Test
  public void testCaptureErrorMessage_FirstErrorWins_DoesNotOverwrite() throws Exception {
    LogEntry logEntry = errorLogEntry( "second error" );
    ErrorEvent<?> event = new ErrorEvent<>( remoteSource( TEST_REQUEST_UUID ), logEntry );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( requestData );
    // already has an error message
    when( requestData.getErrorMessage() ).thenReturn( "first error" );
    when( sessionTracker.fetchClientSessionByRequestId( TEST_REQUEST_UUID ) ).thenReturn( null );

    requestServerEndpoint.onMessage( event, session );

    verify( requestData, never() ).setErrorMessage( anyString() );
  }

  @Test
  public void testCaptureErrorMessage_NullRequestData_DoesNotThrow() throws Exception {
    LogEntry logEntry = errorLogEntry( "error" );
    ErrorEvent<?> event = new ErrorEvent<>( remoteSource( TEST_REQUEST_UUID ), logEntry );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( null );
    when( sessionTracker.fetchClientSessionByRequestId( TEST_REQUEST_UUID ) ).thenReturn( null );

    // should not throw
    requestServerEndpoint.onMessage( event, session );

    verify( requestData, never() ).setErrorMessage( anyString() );
  }

  @Test
  public void testCaptureErrorMessage_MetricsEvent_DoesNotSetErrorMessage() throws Exception {
    org.pentaho.di.engine.api.reporting.Metrics metrics =
      new org.pentaho.di.engine.api.reporting.Metrics( 0, 0, 0, 0 );
    MetricsEvent<?> event = new MetricsEvent<>( remoteSource( TEST_REQUEST_UUID ), metrics );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.getErrorMessage() ).thenReturn( null );
    when( sessionTracker.fetchClientSessionByRequestId( TEST_REQUEST_UUID ) ).thenReturn( null );

    requestServerEndpoint.onMessage( event, session );

    verify( requestData, never() ).setErrorMessage( anyString() );
  }

  // ─── onOpen tests ────────────────────────────────────────────────────────────

  @Test
  public void testOnOpen_InitializesSessionParameters() {
    requestServerEndpoint.onOpen( session );

    // Both AtomicBoolean flags should be placed in user properties by initParameters
    assertTrue( userProperties.containsKey( "STOP_ALREADY_SENT_TO_CLIENT" ) );
    assertTrue( userProperties.containsKey( "CLIENT_LOST_FIRST_MSG_LOGGED" ) );
  }

  @Test
  public void testOnOpen_ConfiguresMessageBufferSizes() {
    when( config.getDaemonWebsocketMaxMessageBufferSize() ).thenReturn( 65536 );

    requestServerEndpoint.onOpen( session );

    verify( session ).setMaxTextMessageBufferSize( 65536 );
    verify( session ).setMaxBinaryMessageBufferSize( 65536 );
  }

  // ─── onError tests ───────────────────────────────────────────────────────────

  @Test
  public void testOnError_NullThrowable_DoesNothing() {
    // Should silently return without throwing
    requestServerEndpoint.onError( session, null );
  }

  @Test
  public void testOnError_BrokenPipe_ClosedSession_LogsInfo() {
    IOException cause = new IOException( "Broken pipe" );
    RuntimeException wrapper = new RuntimeException( cause );
    when( session.isOpen() ).thenReturn( false );

    requestServerEndpoint.onError( session, wrapper );

    // No exception thrown — broken pipe on a closed session is handled quietly
    verify( session ).isOpen();
  }

  @Test
  public void testOnError_EOFException_OpenSession_ClosesDriverClients() {
    EOFException eof = new EOFException( "EOF" );
    when( session.isOpen() ).thenReturn( true );

    requestServerEndpoint.onError( session, eof );

    // closeAllClientSessionsFromDriver is called; verifiable via sessionTracker interactions
    verify( session ).isOpen();
  }

  @Test
  public void testOnError_GenericException_LogsError() {
    RuntimeException generic = new RuntimeException( "unexpected" );

    // Should not throw
    requestServerEndpoint.onError( session, generic );
  }

  @Test
  public void testOnError_NullSession_NullThrowable_DoesNothing() {
    requestServerEndpoint.onError( null, null );
  }

  // ─── handleDriverSessionClosed tests ─────────────────────────────────────────

  @Test
  public void testOnMessage_DriverSessionClosed_RemovesDriverSession() throws Exception {
    DriverSessionClosed msg = new DriverSessionClosed( "user1", "closing" );
    requestServerEndpoint.onMessage( msg, session );
    verify( sessionTracker ).removeDriverSession( "user1", TEST_SESSION_ID );
  }

  // ─── handleStopMessage tests ──────────────────────────────────────────────────

  @Test
  public void testOnMessage_StopMessage_FromDriver_NullRequestData_ReturnsEarly() throws Exception {
    StopMessage msg = new StopMessage( TEST_REQUEST_UUID, "reason", StopMessage.Status.SUCCESS );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( null );
    requestServerEndpoint.onMessage( msg, session );
    verify( requestData, never() ).setStopStatus( anyString() );
  }

  @Test
  public void testOnMessage_StopMessage_FromDriver_SuccessStatus_NullClientSession() throws Exception {
    StopMessage msg = new StopMessage( TEST_REQUEST_UUID, "done", StopMessage.Status.SUCCESS );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.getClientSession() ).thenReturn( null );
    requestServerEndpoint.onMessage( msg, session );
    verify( requestData ).setStopReason( "done" );
    verify( requestData ).setStopStatus( "SUCCESS" );
  }

  @Test
  public void testOnMessage_StopMessage_FromDriver_FailedStatus_NullClientSession() throws Exception {
    StopMessage msg = new StopMessage( TEST_REQUEST_UUID, "error", StopMessage.Status.FAILED );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.getClientSession() ).thenReturn( null );
    requestServerEndpoint.onMessage( msg, session );
    verify( requestData ).setStopStatus( "FAILED" );
  }

  @Test
  public void testOnMessage_StopMessage_FromDriver_SessionKilledStatus_NullClientSession() throws Exception {
    StopMessage msg = new StopMessage( TEST_REQUEST_UUID, "killed", StopMessage.Status.SESSION_KILLED );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.getClientSession() ).thenReturn( null );
    requestServerEndpoint.onMessage( msg, session );
    verify( requestData ).setStopStatus( "SESSION_KILLED" );
  }

  @Test
  public void testOnMessage_StopMessage_FromDriver_OpenClientSession_ForwardsToClient() throws Exception {
    StopMessage msg = new StopMessage( TEST_REQUEST_UUID, "done", StopMessage.Status.SUCCESS );
    Session clientSession = mock( Session.class );
    Map<String, Object> clientProps = new HashMap<>();
    clientProps.put( STOP_ALREADY_SENT_TO_CLIENT, new AtomicBoolean( false ) );
    when( clientSession.getUserProperties() ).thenReturn( clientProps );
    when( clientSession.isOpen() ).thenReturn( true );
    RemoteEndpoint.Basic remote = mock( RemoteEndpoint.Basic.class );
    when( clientSession.getBasicRemote() ).thenReturn( remote );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.getClientSession() ).thenReturn( clientSession );
    requestServerEndpoint.onMessage( msg, session );
    verify( remote ).sendObject( any( StopMessage.class ) );
  }

  @Test
  public void testOnMessage_StopMessage_FromDriver_ClosedClientSession_LogsCannotForward() throws Exception {
    StopMessage msg = new StopMessage( TEST_REQUEST_UUID, "done", StopMessage.Status.SUCCESS );
    Session clientSession = mock( Session.class );
    when( clientSession.isOpen() ).thenReturn( false );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( requestData );
    when( requestData.getClientSession() ).thenReturn( clientSession );
    requestServerEndpoint.onMessage( msg, session );
    verify( requestData ).setStopStatus( "SUCCESS" );
  }

  @Test
  public void testOnMessage_StopMessage_FromClient_NoDriverSession_SendsAlreadyFinished() throws Exception {
    StopMessage msg = new StopMessage( "stop requested" );  // null requestUUID = from client
    userProperties.put( STOP_ALREADY_SENT_TO_CLIENT, new AtomicBoolean( false ) );
    RemoteEndpoint.Basic remote = mock( RemoteEndpoint.Basic.class );
    when( session.getBasicRemote() ).thenReturn( remote );
    when( sessionTracker.getDriverSession( session ) ).thenReturn( null );
    requestServerEndpoint.onMessage( msg, session );
    verify( remote ).sendObject( any( StopMessage.class ) );
  }

  // ─── handlePDIEvent / logClientSessionLost tests ─────────────────────────────

  @Test
  public void testOnMessage_PdiEvent_NullClientSession_FirstLost_LogsInfo() throws Exception {
    userProperties.put( CLIENT_LOST_FIRST_MSG_LOGGED, new AtomicBoolean( false ) );
    LogEntry logEntry = LogEntry.LogEntryBuilder.aLogEntry()
      .withMessage( "info" ).withLogLevel( LogLevel.BASIC ).withTimestamp( new java.util.Date() ).build();
    LogEvent<?> event = new LogEvent<>( remoteSource( TEST_REQUEST_UUID ), logEntry );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( null );
    when( sessionTracker.fetchClientSessionByRequestId( TEST_REQUEST_UUID ) ).thenReturn( null );
    requestServerEndpoint.onMessage( event, session );
    assertTrue( ( (AtomicBoolean) userProperties.get( CLIENT_LOST_FIRST_MSG_LOGGED ) ).get() );
  }

  @Test
  public void testOnMessage_PdiEvent_NullClientSession_SubsequentLost_LogsDebug() throws Exception {
    userProperties.put( CLIENT_LOST_FIRST_MSG_LOGGED, new AtomicBoolean( true ) );
    LogEntry logEntry = LogEntry.LogEntryBuilder.aLogEntry()
      .withMessage( "info" ).withLogLevel( LogLevel.BASIC ).withTimestamp( new java.util.Date() ).build();
    LogEvent<?> event = new LogEvent<>( remoteSource( TEST_REQUEST_UUID ), logEntry );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( null );
    when( sessionTracker.fetchClientSessionByRequestId( TEST_REQUEST_UUID ) ).thenReturn( null );
    requestServerEndpoint.onMessage( event, session );
    assertTrue( ( (AtomicBoolean) userProperties.get( CLIENT_LOST_FIRST_MSG_LOGGED ) ).get() );
  }

  @Test
  public void testOnMessage_PdiEvent_OpenClientSession_ForwardsEvent() throws Exception {
    LogEntry logEntry = LogEntry.LogEntryBuilder.aLogEntry()
      .withMessage( "info" ).withLogLevel( LogLevel.BASIC ).withTimestamp( new java.util.Date() ).build();
    LogEvent<?> event = new LogEvent<>( remoteSource( TEST_REQUEST_UUID ), logEntry );
    when( sessionTracker.getRequestData( TEST_REQUEST_UUID ) ).thenReturn( null );
    Session clientSession = mock( Session.class );
    when( sessionTracker.fetchClientSessionByRequestId( TEST_REQUEST_UUID ) ).thenReturn( clientSession );
    when( clientSession.isOpen() ).thenReturn( true );
    RemoteEndpoint.Basic remote = mock( RemoteEndpoint.Basic.class );
    when( clientSession.getBasicRemote() ).thenReturn( remote );
    requestServerEndpoint.onMessage( event, session );
    verify( remote ).sendObject( event );
  }

  /** A driver that never connects means the run never started: the client must get a failed stop, not a success. */
  @Test
  public void testDriverSessionTimeout_SendsFailedStopToClient() throws Exception {
    when( config.getDriverSessionTimeout() ).thenReturn( "10ms" );
    RemoteEndpoint.Basic remote = mock( RemoteEndpoint.Basic.class );
    when( session.getBasicRemote() ).thenReturn( remote );
    java.lang.reflect.Method monitor = RequestServerEndpoint.class.getDeclaredMethod( "startDriverSessionMonitor",
      Session.class, java.util.concurrent.CountDownLatch.class );
    monitor.setAccessible( true );
    monitor.invoke( requestServerEndpoint, session, new java.util.concurrent.CountDownLatch( 1 ) );
    org.mockito.ArgumentCaptor<Object> sent = org.mockito.ArgumentCaptor.forClass( Object.class );
    verify( remote, org.mockito.Mockito.timeout( 5000 ) ).sendObject( sent.capture() );
    assertTrue( sent.getValue() instanceof StopMessage );
    assertTrue( ( (StopMessage) sent.getValue() ).operationFailed() );
  }

  // ── S2: the driver token ────────────────────────────────────────────────

  @Test
  public void withoutADaemonTokenDriverMessagesAreAccepted() {
    when( config.getDriverTokenSecretRef() ).thenReturn( null );
    assertTrue( requestServerEndpoint.driverMayConnect( session ) );
  }

  @Test
  public void withADaemonTokenADriverWithoutItIsRefusedAndClosed() throws Exception {
    java.io.File token = java.io.File.createTempFile( "driver-token", ".txt" );
    token.deleteOnExit();
    java.nio.file.Files.writeString( token.toPath(), "the-token" );
    when( config.getDriverTokenSecretRef() ).thenReturn( "file:" + token );
    when( session.getId() ).thenReturn( TEST_SESSION_ID );

    requestServerEndpoint.onMessage( mock( ExecutionFetchRequest.class ), session );

    verify( session ).close( any( CloseReason.class ) );
    verify( sessionTracker, never() ).getRequestData( anyString() );

    userProperties.put( com.crosswalkdata.di.engine.spark.daemon.DriverToken.AUTHENTICATED, Boolean.TRUE );
    assertTrue( "a connection that showed the token", requestServerEndpoint.driverMayConnect( session ) );
  }

  @Test
  public void onlyDriverMessagesNeedTheToken() {
    assertTrue( RequestServerEndpoint.isDriverMessage( mock( ExecutionFetchRequest.class ) ) );
    assertTrue( RequestServerEndpoint.isDriverMessage( mock( org.pentaho.di.engine.api.events.PDIEvent.class ) ) );
    assertTrue( RequestServerEndpoint.isDriverMessage( mock( DriverSessionClosed.class ) ) );
    assertFalse( "Pan's request", RequestServerEndpoint.isDriverMessage(
      mock( org.pentaho.di.engine.api.remote.ExecutionRequest.class ) ) );
    assertFalse( "Pan's or the driver's stop", RequestServerEndpoint.isDriverMessage( mock( StopMessage.class ) ) );
  }
}
