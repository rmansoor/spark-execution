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

package com.pentaho.di.engine.spark.daemon.rest.v1.converter;

import com.pentaho.di.engine.spark.daemon.rest.v1.response.EndpointInfo;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.RequestInfo;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.SessionInfo;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.SparkAppInfo;
import com.pentaho.di.engine.spark.daemon.session.RequestData;
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.SparkResourceManagerService;
import jakarta.websocket.CloseReason;
import jakarta.websocket.Session;
import org.apache.spark.launcher.SparkAppHandle;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

/**
 * Unit tests for RequestInfoConverter.
 * Tests the conversion of RequestData objects to RequestInfo POJOs.
 *
 * @author fcamara
 */
public class RequestInfoConverterTest {

  private static final String REQUEST_ID = "request-123";
  private static final String USER_ID = "testUser";
  private static final String SESSION_ID_CLIENT = "client-session-456";
  private static final String SESSION_ID_DRIVER = "driver-session-789";
  private static final String DEFAULT_UUID = "default-uuid";
  private static final String UNKNOWN_UUID = "unknown";

  @InjectMocks
  private RequestInfoConverter requestInfoConverter;

  @Mock
  private SessionConverter sessionConverter;

  @Mock
  private SparkAppConverter sparkAppConverter;

  @Mock
  private SparkResourceManagerService sparkResourceManagerService;

  @Mock
  private Session clientSession;

  @Mock
  private Session driverSession;

  @Mock
  private SparkAppHandle sparkAppHandle;

  @Mock
  private CloseReason clientCloseReason;

  private SessionInfo clientSessionInfo;
  private SessionInfo driverSessionInfo;
  private SparkAppInfo sparkAppInfo;

  private AutoCloseable closeable;

  @Before
  public void setUp() {
    closeable = MockitoAnnotations.openMocks( this );

    // Create SessionInfo objects for mock responses
    clientSessionInfo = new SessionInfo( SESSION_ID_CLIENT );
    driverSessionInfo = new SessionInfo( SESSION_ID_DRIVER );
    sparkAppInfo = new SparkAppInfo( "app-123", SparkAppHandle.State.RUNNING );

    // Setup common mock behaviors
    when( clientSession.getId() ).thenReturn( SESSION_ID_CLIENT );
    when( clientSession.isOpen() ).thenReturn( true );
    when( driverSession.getId() ).thenReturn( SESSION_ID_DRIVER );
    when( driverSession.isOpen() ).thenReturn( true );
    when( sparkAppHandle.getState() ).thenReturn( SparkAppHandle.State.RUNNING );

    // Setup SessionConverter mock behavior
    when( sessionConverter.toSessionInfo( clientSession ) ).thenReturn( clientSessionInfo );
    when( sessionConverter.toSessionInfo( driverSession ) ).thenReturn( driverSessionInfo );

    // Setup SparkAppConverter mock behavior
    when( sparkAppConverter.toSparkAppInfo( sparkAppHandle ) ).thenReturn( sparkAppInfo );

    // Default resource manager service behaviour — returns the defaultSparkAppInfo (2nd arg) as-is.
    when( sparkResourceManagerService.resolveSparkAppInfo( any( RequestData.class ), any() ) )
      .thenAnswer( invocation -> invocation.getArgument( 1 ) );
  }

  @After
  public void tearDown() throws Exception {
    if ( closeable != null ) {
      closeable.close();
    }
  }

  /**
   * Test converting null RequestData returns null
   */
  @Test
  public void testToRequestsInfo_NullInput() {
    RequestInfo result = requestInfoConverter.toRequestsInfo( null );
    assertNull( "Result should be null for null input", result );
  }

  /**
   * Test converting RequestData with only request ID
   */
  @Test
  public void testToRequestsInfo_MinimalRequestData() {
    RequestData requestData = new RequestData.Builder()
      .withRequestID( REQUEST_ID )
      .build();

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Request UUID should match", REQUEST_ID, result.getRequestUUID() );
    assertNotNull( "Endpoints map should not be null", result.getEndpoints() );
    assertTrue( "Endpoints map should be empty", result.getEndpoints().isEmpty() );
    assertNull( "Spark app should be null", result.getSparkApp() );
  }

  /**
   * Test converting RequestData with client session
   */
  @Test
  public void testToRequestsInfo_WithClientSession() {
    RequestData requestData = createRequestDataWithClientSession();

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Request UUID should match", REQUEST_ID, result.getRequestUUID() );
    assertNotNull( "Endpoints map should not be null", result.getEndpoints() );
    assertTrue( "Endpoints should contain client", result.getEndpoints().containsKey( "client" ) );

    EndpointInfo clientEndpoint = result.getEndpoints().get( "client" );
    assertNotNull( "Client endpoint should not be null", clientEndpoint );
    assertNotNull( "Client session info should not be null", clientEndpoint.getSession() );
    assertEquals( "Client session ID should match", SESSION_ID_CLIENT, clientEndpoint.getSession().getId() );
  }

  /**
   * Test converting RequestData with client session and close reason
   */
  @Test
  public void testToRequestsInfo_WithClientSessionAndCloseReason() {
    when( clientCloseReason.getCloseCode() ).thenReturn( CloseReason.CloseCodes.NORMAL_CLOSURE );
    when( clientCloseReason.getReasonPhrase() ).thenReturn( "Normal closure" );

    Map<String, Object> properties = new ConcurrentHashMap<>();
    properties.put( "clientCloseReason", clientCloseReason );

    RequestData requestData = new RequestData.Builder()
      .withRequestID( REQUEST_ID )
      .withUserID( USER_ID )
      .withClientSession( clientSession )
      .withProperties( properties )
      .build();

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( "Result should not be null", result );
    EndpointInfo clientEndpoint = result.getEndpoints().get( "client" );
    assertNotNull( "Client endpoint should not be null", clientEndpoint );
    assertNotNull( "Close reason info should not be null", clientEndpoint.getCloseReason() );
    assertEquals( "Close code should match", 1000, clientEndpoint.getCloseReason().getCloseCode() );
  }

  /**
   * Test converting RequestData with driver session
   */
  @Test
  public void testToRequestsInfo_WithDriverSession() {
    RequestData requestData = createRequestDataWithDriverSession();

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Request UUID should match", REQUEST_ID, result.getRequestUUID() );
    assertNotNull( "Endpoints map should not be null", result.getEndpoints() );
    assertTrue( "Endpoints should contain driver", result.getEndpoints().containsKey( "driver" ) );

    EndpointInfo driverEndpoint = result.getEndpoints().get( "driver" );
    assertNotNull( "Driver endpoint should not be null", driverEndpoint );
    assertNotNull( "Driver session info should not be null", driverEndpoint.getSession() );
    assertEquals( "Driver session ID should match", SESSION_ID_DRIVER, driverEndpoint.getSession().getId() );
  }

  /**
   * Test converting RequestData with both client and driver sessions
   */
  @Test
  public void testToRequestsInfo_WithBothSessions() {
    RequestData requestData = createRequestDataWithBothSessions();

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Request UUID should match", REQUEST_ID, result.getRequestUUID() );
    assertNotNull( "Endpoints map should not be null", result.getEndpoints() );
    assertEquals( "Endpoints should contain 2 entries", 2, result.getEndpoints().size() );
    assertTrue( "Endpoints should contain client", result.getEndpoints().containsKey( "client" ) );
    assertTrue( "Endpoints should contain driver", result.getEndpoints().containsKey( "driver" ) );
  }

  /**
   * Test converting RequestData with SparkAppHandle
   */
  @Test
  public void testToRequestsInfo_WithSparkAppHandle() {
    RequestData requestData = createRequestDataWithSparkApp();

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Request UUID should match", REQUEST_ID, result.getRequestUUID() );
    assertNotNull( "Spark app should not be null", result.getSparkApp() );
    assertEquals( "Spark app state should match", "RUNNING", result.getSparkApp().getState().getName() );
  }

  /**
   * Test converting RequestData with spark config
   */
  @Test
  public void testToRequestsInfo_WithSparkConfig() {
    RequestData requestData = createRequestDataWithSparkConfig();

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( "Result should not be null", result );
    assertNotNull( "Spark config should not be null", result.getSparkConfig() );
    assertEquals( "Spark config should have 2 entries", 2, result.getSparkConfig().size() );
    assertEquals( "Driver memory should match", "4g", result.getSparkConfig().get( "spark.driver.memory" ) );
    assertEquals( "Executor memory should match", "2g", result.getSparkConfig().get( "spark.executor.memory" ) );
  }

  /**
   * Test converting complete RequestData with all fields
   */
  @Test
  public void testToRequestsInfo_CompleteRequestData() {
    RequestData requestData = createCompleteRequestData();

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Request UUID should match", REQUEST_ID, result.getRequestUUID() );
    assertEquals( "Endpoints should contain 2 entries", 2, result.getEndpoints().size() );
    assertNotNull( "Spark app should not be null", result.getSparkApp() );
    assertEquals( "Spark config should have entries", 2, result.getSparkConfig().size() );
  }

  /**
   * Test createRequestsInfo delegates to toRequestsInfo
   */
  @Test
  public void testCreateRequestsInfo() {
    RequestData requestData = createRequestDataWithClientSession();

    RequestInfo result = requestInfoConverter.createRequestsInfo( requestData );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Request UUID should match", REQUEST_ID, result.getRequestUUID() );
  }

  /**
   * Test createRequestsInfo with null returns null
   */
  @Test
  public void testCreateRequestsInfo_NullInput() {
    RequestInfo result = requestInfoConverter.createRequestsInfo( null );
    assertNull( "Result should be null for null input", result );
  }

  /**
   * Test toRequestsInfoSafe with null and default UUID
   */
  @Test
  public void testToRequestsInfoSafe_WithDefaultUUID() {
    RequestInfo result = requestInfoConverter.toRequestsInfoSafe( null, DEFAULT_UUID );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Request UUID should be default", DEFAULT_UUID, result.getRequestUUID() );
    assertNotNull( "Endpoints should be initialized", result.getEndpoints() );
    assertTrue( "Endpoints should be empty", result.getEndpoints().isEmpty() );
  }

  /**
   * Test toRequestsInfoSafe with valid RequestData and default UUID
   */
  @Test
  public void testToRequestsInfoSafe_WithValidRequestData() {
    RequestData requestData = createRequestDataWithClientSession();

    RequestInfo result = requestInfoConverter.toRequestsInfoSafe( requestData, DEFAULT_UUID );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Request UUID should match original", REQUEST_ID, result.getRequestUUID() );
    assertTrue( "Endpoints should contain client", result.getEndpoints().containsKey( "client" ) );
  }

  /**
   * Test toRequestsInfoSafe with null returns unknown UUID
   */
  @Test
  public void testToRequestsInfoSafe_UnknownUUID() {
    RequestInfo result = requestInfoConverter.toRequestsInfoSafe( null );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Request UUID should be unknown", UNKNOWN_UUID, result.getRequestUUID() );
    assertNotNull( "Endpoints should be initialized", result.getEndpoints() );
    assertTrue( "Endpoints should be empty", result.getEndpoints().isEmpty() );
  }

  /**
   * Test toRequestsInfoSafe with valid RequestData
   */
  @Test
  public void testToRequestsInfoSafe_WithValidRequestDataNoDefault() {
    RequestData requestData = createRequestDataWithClientSession();

    RequestInfo result = requestInfoConverter.toRequestsInfoSafe( requestData );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Request UUID should match original", REQUEST_ID, result.getRequestUUID() );
    assertTrue( "Endpoints should contain client", result.getEndpoints().containsKey( "client" ) );
  }

  // ========== Tests for startTime and completedTime mapping ==========

  /**
   * Test that startTime is correctly mapped when present in RequestData properties
   */
  @Test
  public void testToRequestsInfo_WithStartTime() {
    java.util.Date startTime = new java.util.Date();
    Map<String, Object> properties = new ConcurrentHashMap<>();
    properties.put( "startTime", startTime );

    RequestData requestData = new RequestData.Builder()
      .withRequestID( REQUEST_ID )
      .withUserID( USER_ID )
      .withProperties( properties )
      .build();

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( "Result should not be null", result );
    assertNotNull( "Start time should not be null", result.getStartTime() );
    assertEquals( "Start time should match", startTime, result.getStartTime() );
    assertNull( "Completed time should be null when not set", result.getCompletedTime() );
  }

  /**
   * Test that completedTime is correctly mapped when present in RequestData properties
   */
  @Test
  public void testToRequestsInfo_WithCompletedTime() {
    java.util.Date completedTime = new java.util.Date();
    Map<String, Object> properties = new ConcurrentHashMap<>();
    properties.put( "completedTime", completedTime );

    RequestData requestData = new RequestData.Builder()
      .withRequestID( REQUEST_ID )
      .withUserID( USER_ID )
      .withProperties( properties )
      .build();

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( "Result should not be null", result );
    assertNull( "Start time should be null when not set", result.getStartTime() );
    assertNotNull( "Completed time should not be null", result.getCompletedTime() );
    assertEquals( "Completed time should match", completedTime, result.getCompletedTime() );
  }

  /**
   * Test that both startTime and completedTime are correctly mapped when both are present
   */
  @Test
  public void testToRequestsInfo_WithBothStartAndCompletedTime() {
    java.util.Date startTime = new java.util.Date( System.currentTimeMillis() - 10000 );
    java.util.Date completedTime = new java.util.Date();
    Map<String, Object> properties = new ConcurrentHashMap<>();
    properties.put( "startTime", startTime );
    properties.put( "completedTime", completedTime );

    RequestData requestData = new RequestData.Builder()
      .withRequestID( REQUEST_ID )
      .withUserID( USER_ID )
      .withProperties( properties )
      .withClientSession( clientSession )
      .build();

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( "Result should not be null", result );
    assertNotNull( "Start time should not be null", result.getStartTime() );
    assertNotNull( "Completed time should not be null", result.getCompletedTime() );
    assertEquals( "Start time should match", startTime, result.getStartTime() );
    assertEquals( "Completed time should match", completedTime, result.getCompletedTime() );
    assertTrue( "Start time should be before completed time",
      result.getStartTime().before( result.getCompletedTime() ) );
  }

  /**
   * Test that startTime and completedTime are null when not present in properties
   */
  @Test
  public void testToRequestsInfo_WithoutTimestamps() {
    RequestData requestData = new RequestData.Builder()
      .withRequestID( REQUEST_ID )
      .withUserID( USER_ID )
      .withClientSession( clientSession )
      .build();

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( "Result should not be null", result );
    assertNull( "Start time should be null when not in properties", result.getStartTime() );
    assertNull( "Completed time should be null when not in properties", result.getCompletedTime() );
  }

  /**
   * Test that missing startTime property is handled correctly (returns null)
   */
  @Test
  public void testToRequestsInfo_WithMissingStartTime() {
    Map<String, Object> properties = new ConcurrentHashMap<>();
    properties.put( "someOtherProperty", "value" );

    RequestData requestData = new RequestData.Builder()
      .withRequestID( REQUEST_ID )
      .withUserID( USER_ID )
      .withProperties( properties )
      .build();

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( "Result should not be null", result );
    assertNull( "Start time should be null when property is missing", result.getStartTime() );
  }

  /**
   * Test that missing completedTime property is handled correctly (returns null)
   */
  @Test
  public void testToRequestsInfo_WithMissingCompletedTime() {
    Map<String, Object> properties = new ConcurrentHashMap<>();
    properties.put( "someOtherProperty", "value" );

    RequestData requestData = new RequestData.Builder()
      .withRequestID( REQUEST_ID )
      .withUserID( USER_ID )
      .withProperties( properties )
      .build();

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( "Result should not be null", result );
    assertNull( "Completed time should be null when property is missing", result.getCompletedTime() );
  }

  /**
   * Test that timestamps are correctly mapped in complete RequestData with all fields
   */
  @Test
  public void testToRequestsInfo_CompleteRequestDataWithTimestamps() {
    java.util.Date startTime = new java.util.Date( System.currentTimeMillis() - 30000 );
    java.util.Date completedTime = new java.util.Date();

    Map<String, Object> properties = new ConcurrentHashMap<>();
    properties.put( "startTime", startTime );
    properties.put( "completedTime", completedTime );
    properties.put( "sparkAppHandle", sparkAppHandle );

    Map<String, String> sparkConfig = new ConcurrentHashMap<>();
    sparkConfig.put( "spark.driver.memory", "4g" );
    sparkConfig.put( "spark.executor.memory", "2g" );

    RequestData requestData = new RequestData.Builder()
      .withRequestID( REQUEST_ID )
      .withUserID( USER_ID )
      .withClientSession( clientSession )
      .withDriverSession( driverSession )
      .withProperties( properties )
      .withSparkConfig( sparkConfig )
      .build();

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Request UUID should match", REQUEST_ID, result.getRequestUUID() );
    assertNotNull( "Start time should not be null", result.getStartTime() );
    assertNotNull( "Completed time should not be null", result.getCompletedTime() );
    assertEquals( "Start time should match", startTime, result.getStartTime() );
    assertEquals( "Completed time should match", completedTime, result.getCompletedTime() );
    assertEquals( "Endpoints should contain 2 entries", 2, result.getEndpoints().size() );
    assertNotNull( "Spark app should not be null", result.getSparkApp() );
    assertEquals( "Spark config should have entries", 2, result.getSparkConfig().size() );
  }

  /**
   * Test that startTime without completedTime represents an active request
   */
  @Test
  public void testToRequestsInfo_ActiveRequestWithStartTimeOnly() {
    java.util.Date startTime = new java.util.Date();
    Map<String, Object> properties = new ConcurrentHashMap<>();
    properties.put( "startTime", startTime );
    properties.put( "sparkAppHandle", sparkAppHandle );

    RequestData requestData = new RequestData.Builder()
      .withRequestID( REQUEST_ID )
      .withUserID( USER_ID )
      .withClientSession( clientSession )
      .withDriverSession( driverSession )
      .withProperties( properties )
      .build();

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( "Result should not be null", result );
    assertNotNull( "Start time should not be null", result.getStartTime() );
    assertNull( "Completed time should be null for active request", result.getCompletedTime() );
    assertEquals( "Start time should match", startTime, result.getStartTime() );
  }

  /**
   * Test that both timestamps represent a completed/historical request
   */
  @Test
  public void testToRequestsInfo_CompletedRequestWithBothTimestamps() {
    java.util.Date startTime = new java.util.Date( System.currentTimeMillis() - 60000 );
    java.util.Date completedTime = new java.util.Date();
    Map<String, Object> properties = new ConcurrentHashMap<>();
    properties.put( "startTime", startTime );
    properties.put( "completedTime", completedTime );

    RequestData requestData = new RequestData.Builder()
      .withRequestID( REQUEST_ID )
      .withUserID( USER_ID )
      .withProperties( properties )
      .build();

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( "Result should not be null", result );
    assertNotNull( "Start time should not be null", result.getStartTime() );
    assertNotNull( "Completed time should not be null", result.getCompletedTime() );
    assertTrue( "Completed time should be after start time",
      result.getCompletedTime().after( result.getStartTime() ) );
  }

  /**
   * Test that timestamps in safe methods are also correctly propagated
   */
  @Test
  public void testToRequestsInfoSafe_WithTimestamps() {
    java.util.Date startTime = new java.util.Date();
    Map<String, Object> properties = new ConcurrentHashMap<>();
    properties.put( "startTime", startTime );

    RequestData requestData = new RequestData.Builder()
      .withRequestID( REQUEST_ID )
      .withUserID( USER_ID )
      .withProperties( properties )
      .build();

    RequestInfo result = requestInfoConverter.toRequestsInfoSafe( requestData, DEFAULT_UUID );

    assertNotNull( "Result should not be null", result );
    assertNotNull( "Start time should not be null", result.getStartTime() );
    assertEquals( "Start time should match", startTime, result.getStartTime() );
    assertNull( "Completed time should be null", result.getCompletedTime() );
  }

  // Helper methods to create test data

  private RequestData createRequestDataWithClientSession() {
    return new RequestData.Builder()
      .withRequestID( REQUEST_ID )
      .withUserID( USER_ID )
      .withClientSession( clientSession )
      .build();
  }

  private RequestData createRequestDataWithDriverSession() {
    return new RequestData.Builder()
      .withRequestID( REQUEST_ID )
      .withUserID( USER_ID )
      .withDriverSession( driverSession )
      .build();
  }

  private RequestData createRequestDataWithBothSessions() {
    return new RequestData.Builder()
      .withRequestID( REQUEST_ID )
      .withUserID( USER_ID )
      .withClientSession( clientSession )
      .withDriverSession( driverSession )
      .build();
  }

  private RequestData createRequestDataWithSparkApp() {
    Map<String, Object> properties = new ConcurrentHashMap<>();
    properties.put( "sparkAppHandle", sparkAppHandle );

    return new RequestData.Builder()
      .withRequestID( REQUEST_ID )
      .withUserID( USER_ID )
      .withProperties( properties )
      .build();
  }

  private RequestData createRequestDataWithSparkConfig() {
    Map<String, String> sparkConfig = new ConcurrentHashMap<>();
    sparkConfig.put( "spark.driver.memory", "4g" );
    sparkConfig.put( "spark.executor.memory", "2g" );

    return new RequestData.Builder()
      .withRequestID( REQUEST_ID )
      .withUserID( USER_ID )
      .withSparkConfig( sparkConfig )
      .build();
  }

  private RequestData createCompleteRequestData() {
    Map<String, Object> properties = new ConcurrentHashMap<>();
    properties.put( "sparkAppHandle", sparkAppHandle );

    Map<String, String> sparkConfig = new ConcurrentHashMap<>();
    sparkConfig.put( "spark.driver.memory", "4g" );
    sparkConfig.put( "spark.executor.memory", "2g" );

    return new RequestData.Builder()
      .withRequestID( REQUEST_ID )
      .withUserID( USER_ID )
      .withClientSession( clientSession )
      .withDriverSession( driverSession )
      .withProperties( properties )
      .withSparkConfig( sparkConfig )
      .build();
  }

  // ─── stopReasonInfo mapping tests ───────────────────────────────────────────

  @Test
  public void testToRequestsInfo_MapsAllStopReasonFieldsIntoStopReasonInfo() {
    RequestData requestData = createCompleteRequestData();
    requestData.setStopStatus( "FAILED" );
    requestData.setStopReason( "Error executing transformation" );
    requestData.setErrorMessage( "java.net.UnknownHostException: FAILURE" );
    when( sparkResourceManagerService.resolveSparkAppInfo( any(), any() ) ).thenReturn( null );

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( result.getStopReasonInfo() );
    assertEquals( "FAILED", result.getStopReasonInfo().getStatus() );
    assertEquals( "Error executing transformation", result.getStopReasonInfo().getReasonPhrase() );
    assertEquals( "java.net.UnknownHostException: FAILURE", result.getStopReasonInfo().getErrorMessage() );
  }

  @Test
  public void testToRequestsInfo_StopReasonInfo_NullWhenNoStopFields() {
    RequestData requestData = createCompleteRequestData();
    // No stopStatus, stopReason, or errorMessage set
    when( sparkResourceManagerService.resolveSparkAppInfo( any(), any() ) ).thenReturn( null );

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNull( result.getStopReasonInfo() );
  }

  @Test
  public void testToRequestsInfo_StopReasonInfo_PresentWithOnlyStatus() {
    RequestData requestData = createCompleteRequestData();
    requestData.setStopStatus( "SUCCESS" );
    when( sparkResourceManagerService.resolveSparkAppInfo( any(), any() ) ).thenReturn( null );

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( result.getStopReasonInfo() );
    assertEquals( "SUCCESS", result.getStopReasonInfo().getStatus() );
    assertNull( result.getStopReasonInfo().getReasonPhrase() );
    assertNull( result.getStopReasonInfo().getErrorMessage() );
  }

  @Test
  public void testToRequestsInfo_StopReasonInfo_NullErrorMessage_WhenNotSet() {
    RequestData requestData = createCompleteRequestData();
    requestData.setStopStatus( "FAILED" );
    requestData.setStopReason( "Error executing transformation" );
    // errorMessage intentionally not set
    when( sparkResourceManagerService.resolveSparkAppInfo( any(), any() ) ).thenReturn( null );

    RequestInfo result = requestInfoConverter.toRequestsInfo( requestData );

    assertNotNull( result.getStopReasonInfo() );
    assertNull( result.getStopReasonInfo().getErrorMessage() );
  }
}

