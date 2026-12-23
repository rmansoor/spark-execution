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

package com.pentaho.di.engine.spark.daemon.session;

import com.pentaho.di.engine.spark.daemon.rest.v1.converter.RequestInfoConverter;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.RequestInfo;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.SparkAppInfo;
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.SparkResourceManagerService;
import jakarta.websocket.Session;
import org.apache.spark.launcher.SparkAppHandle;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.pentaho.di.engine.api.remote.ExecutionRequest;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for SessionTrackerHistory.
 * Tests the time-based cache functionality for tracking removed requests.
 *
 * @author fcamara
 */
public class SessionTrackerHistoryTest {

  private static final String REQUEST_ID_1 = "request-123";
  private static final String REQUEST_ID_2 = "request-456";
  private static final String REQUEST_ID_3 = "request-789";
  private static final String USER_ID = "testUser";
  private static final String DRIVER_MEMORY = "4g";
  private static final String EXECUTOR_MEMORY = "2g";

  private SessionTrackerHistory sessionTrackerHistory;

  @Mock
  private Session clientSession;

  @Mock
  private ExecutionRequest executionRequest;

  @Mock
  private SparkAppHandle sparkAppHandle;

  @Mock
  private RequestInfoConverter requestInfoConverter;

  @Mock
  private SparkResourceManagerService sparkResourceManagerService;

  private AutoCloseable closeable;

  @Before
  public void setUp() {
    closeable = MockitoAnnotations.openMocks( this );
    sessionTrackerHistory = new SessionTrackerHistory( 5, TimeUnit.MINUTES, requestInfoConverter,
        sparkResourceManagerService );

    // Default: no listener already registered (non-k8s behaviour)
    when( sparkResourceManagerService.isListenerAlreadyRegistered( any( RequestData.class ) ) ).thenReturn( false );

    // Setup default mock behavior for requestInfoConverter
    when( requestInfoConverter.toRequestsInfo( any( RequestData.class ) ) ).thenAnswer( invocation -> {
      RequestData requestData = invocation.getArgument( 0 );
      RequestInfo requestInfo = new RequestInfo();
      requestInfo.setRequestUUID( requestData.getRequestID() );
      if ( requestData.getSparkAppHandle() != null ) {
        requestInfo.setSparkApp( new SparkAppInfo( requestData.getSparkAppHandle() ) );
      }
      return requestInfo;
    } );
  }

  @After
  public void tearDown() throws Exception {
    if ( closeable != null ) {
      closeable.close();
    }
  }



  /**
   * Test default constructor creates instance with 5 minute expiration
   */
  @Test
  public void testDefaultConstructor() {
    SessionTrackerHistory history = new SessionTrackerHistory();
    assertNotNull( "SessionTrackerHistory should be created", history );
  }

  /**
   * Test parameterized constructor with custom expiration time
   */
  @Test
  public void testParameterizedConstructor() {
    SessionTrackerHistory history = new SessionTrackerHistory( 10, TimeUnit.SECONDS );
    assertNotNull( "SessionTrackerHistory with custom expiration should be created", history );
  }

  /**
   * Test adding a valid request to history
   */
  @Test
  public void testAddRequestToHistory() {
    RequestData requestData = createRequestData( REQUEST_ID_1 );

    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, requestData );

    assertTrue( "Request should exist in history",
      sessionTrackerHistory.containsRequest( REQUEST_ID_1 ) );
    assertEquals( "History should contain 1 entry", 1, sessionTrackerHistory.getTotalHistorySize() );
  }

  /**
   * Test adding null request ID does not add to history
   */
  @Test
  public void testAddRequestWithNullRequestId() {
    RequestData requestData = createRequestData( REQUEST_ID_1 );

    sessionTrackerHistory.addRequestToHistory( null, requestData );

    assertEquals( "History should be empty", 0, sessionTrackerHistory.getTotalHistorySize() );
  }

  /**
   * Test adding null request data does not add to history
   */
  @Test
  public void testAddRequestWithNullRequestData() {
    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, null );

    assertEquals( "History should be empty", 0, sessionTrackerHistory.getTotalHistorySize() );
  }

  /**
   * Test adding request with SparkAppHandle attaches SparkAppInfoListener
   * when isListenerAlreadyRegistered returns false (default/non-Kubernetes behavior)
   */
  @Test
  public void testAddRequestWithSparkAppHandle() {
    RequestData requestData = createRequestData( REQUEST_ID_1 );
    requestData.setSparkAppHandle( sparkAppHandle );
    when( sparkAppHandle.getAppId() ).thenReturn( "app-123" );
    when( sparkAppHandle.getState() ).thenReturn( SparkAppHandle.State.RUNNING );
    // Explicitly set to return false — standard behavior without Kubernetes resource manager
    when( sparkResourceManagerService.isListenerAlreadyRegistered( requestData ) ).thenReturn( false );

    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, requestData );

    assertTrue( "Request should exist in history",
      sessionTrackerHistory.containsRequest( REQUEST_ID_1 ) );
    RequestInfo retrievedInfo = sessionTrackerHistory.getRequestFromHistory( REQUEST_ID_1 );
    assertNotNull( "Retrieved request info should not be null", retrievedInfo );
    assertNotNull( "SparkAppInfo should be present", retrievedInfo.getSparkApp() );

    // Verify that isListenerAlreadyRegistered was called with the correct RequestData
    verify( sparkResourceManagerService ).isListenerAlreadyRegistered( requestData );

    // Verify that SparkAppInfo.SparkAppInfoListener is added to sparkAppHandle
    ArgumentCaptor<SparkAppHandle.Listener> listenerCaptor = ArgumentCaptor.forClass( SparkAppHandle.Listener.class );
    verify( sparkAppHandle ).addListener( listenerCaptor.capture() );
    SparkAppHandle.Listener capturedListener = listenerCaptor.getValue();
    assertTrue( "Listener should be instance of SparkAppInfo.SparkAppInfoListener",
      capturedListener instanceof SparkAppInfo.SparkAppInfoListener );

    // Verify that the listener is associated with the correct SparkAppInfo object
    SparkAppInfo.SparkAppInfoListener sparkAppInfoListener = (SparkAppInfo.SparkAppInfoListener) capturedListener;
    // Simulate a state change and verify it updates the correct SparkAppInfo
    when( sparkAppHandle.getState() ).thenReturn( SparkAppHandle.State.FINISHED );
    sparkAppInfoListener.stateChanged( sparkAppHandle );

    // The retrievedInfo.getSparkApp() should now reflect the state change
    assertEquals( "SparkAppInfo state should be updated by the listener",
      "FINISHED", retrievedInfo.getSparkApp().getState().getName() );
  }

  /**
   * Test adding request with SparkAppHandle when isListenerAlreadyRegistered returns true
   * (e.g., Kubernetes environment where resource manager already registered a listener).
   * In this case, NO listener should be attached by SessionTrackerHistory.
   */
  @Test
  public void testAddRequestWithSparkAppHandle_listenerAlreadyRegistered_True() {
    RequestData requestData = createRequestData( REQUEST_ID_1 );
    requestData.setSparkAppHandle( sparkAppHandle );
    when( sparkAppHandle.getAppId() ).thenReturn( "app-123" );
    when( sparkAppHandle.getState() ).thenReturn( SparkAppHandle.State.RUNNING );
    // Kubernetes resource manager has already registered a listener
    when( sparkResourceManagerService.isListenerAlreadyRegistered( requestData ) ).thenReturn( true );

    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, requestData );

    assertTrue( "Request should exist in history",
      sessionTrackerHistory.containsRequest( REQUEST_ID_1 ) );
    RequestInfo retrievedInfo = sessionTrackerHistory.getRequestFromHistory( REQUEST_ID_1 );
    assertNotNull( "Retrieved request info should not be null", retrievedInfo );
    assertNotNull( "SparkAppInfo should be present", retrievedInfo.getSparkApp() );

    // Verify that isListenerAlreadyRegistered was called with the correct RequestData
    verify( sparkResourceManagerService ).isListenerAlreadyRegistered( requestData );

    // Verify that NO listener was attached by SessionTrackerHistory
    // (because the resource manager already registered one)
    verify( sparkAppHandle, never() ).addListener( any( SparkAppHandle.Listener.class ) );
  }

  /**
   * Test that isListenerAlreadyRegistered is called even when SparkAppHandle is null
   * but no listener should be attached.
   */
  @Test
  public void testAddRequestCallsIsListenerAlreadyRegistered_withNullSparkAppHandle() {
    RequestData requestData = createRequestData( REQUEST_ID_1 );
    // Don't set SparkAppHandle
    when( sparkResourceManagerService.isListenerAlreadyRegistered( requestData ) ).thenReturn( false );

    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, requestData );

    // Verify isListenerAlreadyRegistered was still called despite null SparkAppHandle
    verify( sparkResourceManagerService ).isListenerAlreadyRegistered( requestData );

    // Verify no listener attachment attempt (since SparkAppHandle is null)
    verify( sparkAppHandle, never() ).addListener( any( SparkAppHandle.Listener.class ) );

    assertTrue( "Request should exist in history",
      sessionTrackerHistory.containsRequest( REQUEST_ID_1 ) );
  }

  /**
   * Test that listener is NOT attached when SparkAppHandle is present but SparkAppInfo is null in RequestInfo.
   * isListenerAlreadyRegistered is still called, but the listener attachment is skipped due to the AND condition.
   */
  @Test
  public void testAddRequestSkipsListenerAttachment_withNullSparkAppInfo() {
    RequestData requestData = createRequestData( REQUEST_ID_1 );
    requestData.setSparkAppHandle( sparkAppHandle );
    when( sparkAppHandle.getAppId() ).thenReturn( "app-123" );
    when( sparkAppHandle.getState() ).thenReturn( SparkAppHandle.State.RUNNING );
    when( sparkResourceManagerService.isListenerAlreadyRegistered( requestData ) ).thenReturn( false );

    // Mock converter to return RequestInfo with null SparkAppInfo
    RequestInfo requestInfoWithNullSparkApp = new RequestInfo();
    requestInfoWithNullSparkApp.setRequestUUID( REQUEST_ID_1 );
    requestInfoWithNullSparkApp.setSparkApp( null ); // Explicitly null
    when( requestInfoConverter.toRequestsInfo( requestData ) ).thenReturn( requestInfoWithNullSparkApp );

    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, requestData );

    // Verify isListenerAlreadyRegistered IS still called
    verify( sparkResourceManagerService ).isListenerAlreadyRegistered( requestData );

    // Verify no listener was attached (due to null SparkAppInfo in AND condition)
    verify( sparkAppHandle, never() ).addListener( any( SparkAppHandle.Listener.class ) );

    assertTrue( "Request should still exist in history",
      sessionTrackerHistory.containsRequest( REQUEST_ID_1 ) );
  }

  /**
   * Test that when sparkResourceManagerService is null (non-Spring-injected),
   * addRequestToHistory defaults to "listener not registered" and attaches our own listener.
   * This verifies the null guard behavior for non-Spring deployments.
   */
  @Test
  public void testAddRequestWithNullSparkResourceManagerService() {
    // Create SessionTrackerHistory with null sparkResourceManagerService (simulating non-Spring scenario)
    SessionTrackerHistory noSpringHistory = new SessionTrackerHistory( 5, TimeUnit.MINUTES, requestInfoConverter,
        null ); // null service — no Spring injection

    RequestData requestData = createRequestData( REQUEST_ID_1 );
    requestData.setSparkAppHandle( sparkAppHandle );
    when( sparkAppHandle.getAppId() ).thenReturn( "app-123" );
    when( sparkAppHandle.getState() ).thenReturn( SparkAppHandle.State.RUNNING );

    noSpringHistory.addRequestToHistory( REQUEST_ID_1, requestData );

    assertTrue( "Request should exist in history",
      noSpringHistory.containsRequest( REQUEST_ID_1 ) );
    RequestInfo retrievedInfo = noSpringHistory.getRequestFromHistory( REQUEST_ID_1 );
    assertNotNull( "Retrieved request info should not be null", retrievedInfo );
    assertNotNull( "SparkAppInfo should be present", retrievedInfo.getSparkApp() );

    // Verify that SparkAppInfoListener was attached
    // (because null service defaults to "listener not registered")
    ArgumentCaptor<SparkAppHandle.Listener> listenerCaptor = ArgumentCaptor.forClass( SparkAppHandle.Listener.class );
    verify( sparkAppHandle ).addListener( listenerCaptor.capture() );
    SparkAppHandle.Listener capturedListener = listenerCaptor.getValue();
    assertTrue( "Listener should be instance of SparkAppInfo.SparkAppInfoListener",
      capturedListener instanceof SparkAppInfo.SparkAppInfoListener );
  }

  /**
   * Test that when sparkResourceManagerService is null, but SparkAppHandle is also null,
   * no listener attachment is attempted (short-circuits on SparkAppHandle null check).
   */
  @Test
  public void testAddRequestWithNullServiceAndNullSparkAppHandle() {
    SessionTrackerHistory noSpringHistory = new SessionTrackerHistory( 5, TimeUnit.MINUTES, requestInfoConverter,
        null );

    RequestData requestData = createRequestData( REQUEST_ID_1 );
    // Don't set SparkAppHandle

    noSpringHistory.addRequestToHistory( REQUEST_ID_1, requestData );

    assertTrue( "Request should exist in history",
      noSpringHistory.containsRequest( REQUEST_ID_1 ) );

    // Verify no listener attachment attempt (since SparkAppHandle is null)
    verify( sparkAppHandle, never() ).addListener( any( SparkAppHandle.Listener.class ) );
  }

  /**
   * Test retrieving a request from history
   */
  @Test
  public void testGetRequestFromHistory() {
    RequestData requestData = createRequestData( REQUEST_ID_1 );
    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, requestData );

    RequestInfo requestInfo = sessionTrackerHistory.getRequestFromHistory( REQUEST_ID_1 );

    assertNotNull( "Request info should be retrieved", requestInfo );
    assertEquals( "Request UUID should match", REQUEST_ID_1, requestInfo.getRequestUUID() );
  }

  /**
   * Test retrieving non-existent request returns null
   */
  @Test
  public void testGetNonExistentRequestFromHistory() {
    RequestInfo requestInfo = sessionTrackerHistory.getRequestFromHistory( "non-existent" );

    assertNull( "Non-existent request should return null", requestInfo );
  }

  /**
   * Test retrieving request with null ID returns null
   */
  @Test
  public void testGetRequestWithNullId() {
    RequestInfo requestInfo = sessionTrackerHistory.getRequestFromHistory( null );

    assertNull( "Null request ID should return null", requestInfo );
  }

  /**
   * Test containsRequest returns true for existing request
   */
  @Test
  public void testContainsRequestReturnsTrue() {
    RequestData requestData = createRequestData( REQUEST_ID_1 );
    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, requestData );

    assertTrue( "Should contain the added request",
      sessionTrackerHistory.containsRequest( REQUEST_ID_1 ) );
  }

  /**
   * Test containsRequest returns false for non-existent request
   */
  @Test
  public void testContainsRequestReturnsFalse() {
    assertFalse( "Should not contain non-existent request",
      sessionTrackerHistory.containsRequest( "non-existent" ) );
  }

  /**
   * Test containsRequest with null ID returns false
   */
  @Test
  public void testContainsRequestWithNullId() {
    assertFalse( "Null request ID should return false",
      sessionTrackerHistory.containsRequest( null ) );
  }

  /**
   * Test getTotalHistorySize returns correct count
   */
  @Test
  public void testGetTotalHistorySizeEmpty() {
    assertEquals( "Empty history should have size 0", 0, sessionTrackerHistory.getTotalHistorySize() );
  }

  /**
   * Test getTotalHistorySize with multiple entries
   */
  @Test
  public void testGetTotalHistorySizeWithMultipleEntries() {
    RequestData requestData1 = createRequestData( REQUEST_ID_1 );
    RequestData requestData2 = createRequestData( REQUEST_ID_2 );
    RequestData requestData3 = createRequestData( REQUEST_ID_3 );

    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, requestData1 );
    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_2, requestData2 );
    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_3, requestData3 );

    assertEquals( "History should contain 3 entries", 3, sessionTrackerHistory.getTotalHistorySize() );
  }

  /**
   * Test manually removing a request from history
   */
  @Test
  public void testRemoveRequestFromHistory() {
    RequestData requestData = createRequestData( REQUEST_ID_1 );
    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, requestData );

    sessionTrackerHistory.removeRequestFromHistory( REQUEST_ID_1 );

    assertFalse( "Request should be removed from history",
      sessionTrackerHistory.containsRequest( REQUEST_ID_1 ) );
    assertEquals( "History should be empty", 0, sessionTrackerHistory.getTotalHistorySize() );
  }

  /**
   * Test removing request with null ID does nothing
   */
  @Test
  public void testRemoveRequestWithNullId() {
    RequestData requestData = createRequestData( REQUEST_ID_1 );
    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, requestData );

    sessionTrackerHistory.removeRequestFromHistory( null );

    assertEquals( "History should still contain 1 entry", 1, sessionTrackerHistory.getTotalHistorySize() );
  }

  /**
   * Test removing non-existent request does not throw exception
   */
  @Test
  public void testRemoveNonExistentRequest() {
    sessionTrackerHistory.removeRequestFromHistory( "non-existent" );

    assertEquals( "History should remain empty", 0, sessionTrackerHistory.getTotalHistorySize() );
  }

  /**
   * Test getAllRequestData returns all entries
   */
  @Test
  public void testGetAllRequestData() {
    RequestData requestData1 = createRequestData( REQUEST_ID_1 );
    RequestData requestData2 = createRequestData( REQUEST_ID_2 );

    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, requestData1 );
    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_2, requestData2 );

    Map<String, RequestInfo> allData = sessionTrackerHistory.getAllRequestData();

    assertNotNull( "getAllRequestData should not return null", allData );
    assertEquals( "Should contain 2 entries", 2, allData.size() );
    assertTrue( "Should contain REQUEST_ID_1", allData.containsKey( REQUEST_ID_1 ) );
    assertTrue( "Should contain REQUEST_ID_2", allData.containsKey( REQUEST_ID_2 ) );
  }

  /**
   * Test getAllRequestData returns empty map when history is empty
   */
  @Test
  public void testGetAllRequestDataEmpty() {
    Map<String, RequestInfo> allData = sessionTrackerHistory.getAllRequestData();

    assertNotNull( "getAllRequestData should not return null", allData );
    assertEquals( "Should be empty", 0, allData.size() );
  }

  /**
   * Test clearHistory removes all entries
   */
  @Test
  public void testClearHistory() {
    RequestData requestData1 = createRequestData( REQUEST_ID_1 );
    RequestData requestData2 = createRequestData( REQUEST_ID_2 );

    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, requestData1 );
    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_2, requestData2 );
    assertEquals( "Should contain 2 entries before clear", 2, sessionTrackerHistory.getTotalHistorySize() );

    sessionTrackerHistory.clearHistory();

    assertEquals( "History should be empty after clear", 0, sessionTrackerHistory.getTotalHistorySize() );
    assertFalse( "Should not contain REQUEST_ID_1", sessionTrackerHistory.containsRequest( REQUEST_ID_1 ) );
    assertFalse( "Should not contain REQUEST_ID_2", sessionTrackerHistory.containsRequest( REQUEST_ID_2 ) );
  }

  /**
   * Test clearing already empty history does not throw exception
   */
  @Test
  public void testClearEmptyHistory() {
    sessionTrackerHistory.clearHistory();

    assertEquals( "History should remain empty", 0, sessionTrackerHistory.getTotalHistorySize() );
  }

  /**
   * Test adding same request ID twice updates the entry
   */
  @Test
  public void testAddingSameRequestIdUpdatesEntry() {
    RequestData requestData1 = createRequestData( REQUEST_ID_1 );
    RequestData requestData2 = createRequestData( REQUEST_ID_1 );

    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, requestData1 );
    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, requestData2 );

    assertEquals( "History should contain only 1 entry", 1, sessionTrackerHistory.getTotalHistorySize() );
    assertTrue( "Request should exist in history", sessionTrackerHistory.containsRequest( REQUEST_ID_1 ) );
  }

  /**
   * Test cache expiration after configured time
   */
  @Test
  public void testCacheExpirationAfterConfiguredTime() {
    // Create history with short duration for testing
    SessionTrackerHistory shortLivedHistory = new SessionTrackerHistory( 100, TimeUnit.MILLISECONDS, requestInfoConverter,
        sparkResourceManagerService );
    RequestData requestData = createRequestData( REQUEST_ID_1 );

    shortLivedHistory.addRequestToHistory( REQUEST_ID_1, requestData );
    assertTrue( "Request should exist immediately after adding",
      shortLivedHistory.containsRequest( REQUEST_ID_1 ) );

    // Wait for expiration using Awaitility
    Awaitility.await()
      .pollDelay( 100, TimeUnit.MILLISECONDS )
      .atMost( 200, TimeUnit.MILLISECONDS )
      .until( () -> !shortLivedHistory.containsRequest( REQUEST_ID_1 ) );

    assertFalse( "Request should be expired after 1 second",
      shortLivedHistory.containsRequest( REQUEST_ID_1 ) );
    assertEquals( "History should be empty after expiration", 0, shortLivedHistory.getTotalHistorySize() );
  }

  /**
   * Test that entries remain valid before expiration time
   */
  @Test
  public void testEntriesRemainValidBeforeExpiration() {
    // Create history with 10 second expiration
    SessionTrackerHistory longLivedHistory = new SessionTrackerHistory( 10, TimeUnit.SECONDS, requestInfoConverter,
        sparkResourceManagerService );
    RequestData requestData = createRequestData( REQUEST_ID_1 );

    longLivedHistory.addRequestToHistory( REQUEST_ID_1, requestData );

    // Wait a brief moment then verify still exists (using await to avoid Thread.sleep)
    Awaitility.await()
      .atMost( 1, TimeUnit.SECONDS )
      .until( () -> longLivedHistory.containsRequest( REQUEST_ID_1 ) );

    assertTrue( "Request should still exist after 2 seconds",
      longLivedHistory.containsRequest( REQUEST_ID_1 ) );
    assertEquals( "History should still contain 1 entry", 1, longLivedHistory.getTotalHistorySize() );
  }

  /**
   * Test adding request without SparkAppHandle
   */
  @Test
  public void testAddRequestWithoutSparkAppHandle() {
    RequestData requestData = createRequestData( REQUEST_ID_1 );
    // Don't set SparkAppHandle

    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, requestData );

    assertTrue( "Request should exist in history",
      sessionTrackerHistory.containsRequest( REQUEST_ID_1 ) );
    RequestInfo retrievedInfo = sessionTrackerHistory.getRequestFromHistory( REQUEST_ID_1 );
    assertNotNull( "Retrieved request info should not be null", retrievedInfo );
  }

  /**
   * Test retrieved RequestInfo has correct data
   */
  @Test
  public void testRetrievedRequestInfoHasCorrectData() {
    RequestData requestData = createRequestData( REQUEST_ID_1 );
    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, requestData );

    RequestInfo requestInfo = sessionTrackerHistory.getRequestFromHistory( REQUEST_ID_1 );

    assertNotNull( "Request info should not be null", requestInfo );
    assertEquals( "Request UUID should match", REQUEST_ID_1, requestInfo.getRequestUUID() );
    assertNotNull( "Endpoints should not be null", requestInfo.getEndpoints() );
    assertNotNull( "Spark config should not be null", requestInfo.getSparkConfig() );
  }

  // =========================================================================
  // Removal listener — sparkResourceManagerService.cleanupRequest()
  // =========================================================================

  /**
   * removeRequestFromHistory() triggers cleanupRequest() with the correct request ID.
   * Guava calls the removal listener synchronously on explicit invalidation.
   */
  @Test
  public void testRemovalListener_callsCleanupRequest_onManualRemoval() {
    RequestData requestData = createRequestData( REQUEST_ID_1 );
    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, requestData );

    sessionTrackerHistory.removeRequestFromHistory( REQUEST_ID_1 );

    verify( sparkResourceManagerService ).cleanupRequest( REQUEST_ID_1 );
  }

  /**
   * removeRequestFromHistory() with a null ID must not call cleanupRequest() — the null guard
   * in the removal listener protects against null notification keys.
   */
  @Test
  public void testRemovalListener_doesNotCallCleanupRequest_whenRemovalIdIsNull() {
    RequestData requestData = createRequestData( REQUEST_ID_1 );
    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, requestData );

    sessionTrackerHistory.removeRequestFromHistory( null );

    verify( sparkResourceManagerService, never() ).cleanupRequest( any() );
  }

  /**
   * removeRequestFromHistory() on an ID that was never added must not call cleanupRequest()
   * — no removal notification is fired for absent keys.
   */
  @Test
  public void testRemovalListener_doesNotCallCleanupRequest_whenKeyNotPresent() {
    sessionTrackerHistory.removeRequestFromHistory( REQUEST_ID_1 );

    verify( sparkResourceManagerService, never() ).cleanupRequest( any() );
  }

  /**
   * clearHistory() triggers cleanupRequest() once per entry with its correct request ID.
   * Guava calls the removal listener synchronously on invalidateAll().
   */
  @Test
  public void testRemovalListener_callsCleanupRequest_forEachEntryOnClearHistory() {
    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_1, createRequestData( REQUEST_ID_1 ) );
    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_2, createRequestData( REQUEST_ID_2 ) );
    sessionTrackerHistory.addRequestToHistory( REQUEST_ID_3, createRequestData( REQUEST_ID_3 ) );

    sessionTrackerHistory.clearHistory();

    verify( sparkResourceManagerService ).cleanupRequest( REQUEST_ID_1 );
    verify( sparkResourceManagerService ).cleanupRequest( REQUEST_ID_2 );
    verify( sparkResourceManagerService ).cleanupRequest( REQUEST_ID_3 );
    verify( sparkResourceManagerService, times( 3 ) ).cleanupRequest( any() );
  }

  /**
   * clearHistory() on an empty cache must not call cleanupRequest() at all.
   */
  @Test
  public void testRemovalListener_doesNotCallCleanupRequest_whenCacheIsEmpty() {
    sessionTrackerHistory.clearHistory();

    verify( sparkResourceManagerService, never() ).cleanupRequest( any() );
  }

  /**
   * Time-based expiration triggers cleanupRequest() with the correct request ID.
   * <p>
   * Guava fires the removal listener lazily (only every ~64 reads via postReadCleanup),
   * so a read-poll alone is not sufficient. Instead, after waiting for the entry to expire
   * we call {@code removeRequestFromHistory(requestId)}, which issues a write ({@code invalidate})
   * on the same cache segment. Guava's {@code preWriteCleanup} drains the segment's
   * expiration queue before the write is applied, firing the removal listener with cause
   * {@code EXPIRED} for our entry.
   * </p>
   */
  @Test
  public void testRemovalListener_callsCleanupRequest_onCacheExpiration() {
    SessionTrackerHistory shortLivedHistory =
        new SessionTrackerHistory( 100, TimeUnit.MILLISECONDS, requestInfoConverter, sparkResourceManagerService );
    shortLivedHistory.addRequestToHistory( REQUEST_ID_1, createRequestData( REQUEST_ID_1 ) );

    // Wait until the entry has expired (getIfPresent returns null for an expired entry)
    Awaitility.await()
        .pollDelay( 150, TimeUnit.MILLISECONDS )
        .atMost( 500, TimeUnit.MILLISECONDS )
        .until( () -> !shortLivedHistory.containsRequest( REQUEST_ID_1 ) );

    // Issuing a write (invalidate) on the same key triggers Guava's preWriteCleanup,
    // which drains the segment's expiration queue and fires the removal listener before
    // attempting the explicit removal. cleanupRequest() is therefore called exactly once.
    shortLivedHistory.removeRequestFromHistory( REQUEST_ID_1 );

    verify( sparkResourceManagerService ).cleanupRequest( REQUEST_ID_1 );
  }

  /**
   * When created with null sparkResourceManagerService (non-Spring injection),
   * removeRequestFromHistory() must complete without any exception and must NOT delegate
   * to the shared sparkResourceManagerService mock (because it's null).
   */
  @Test
  public void testRemovalListener_withNullService_doesNotThrow_onManualRemoval() {
    SessionTrackerHistory nullServiceHistory = new SessionTrackerHistory(
        5, TimeUnit.MINUTES, requestInfoConverter, null );

    nullServiceHistory.addRequestToHistory( REQUEST_ID_1, createRequestData( REQUEST_ID_1 ) );
    nullServiceHistory.removeRequestFromHistory( REQUEST_ID_1 ); // must not throw

    // The shared sparkResourceManagerService mock must not have been touched —
    // null service was used, not the mock
    verify( sparkResourceManagerService, never() ).cleanupRequest( any() );
  }

  /**
   * Helper method to create a RequestData object for testing
   */
  private RequestData createRequestData( String requestId ) {
    when( executionRequest.getRequestId() ).thenReturn( requestId );

    RequestData.Builder builder = new RequestData.Builder();
    builder.withRequestID( requestId )
           .withUserID( USER_ID )
           .withClientSession( clientSession )
           .withExecutionRequest( executionRequest )
           .withReuseSparkContext( true )
           .withDriverMemory( DRIVER_MEMORY )
           .withExecutorMemory( EXECUTOR_MEMORY );

    return builder.build();
  }
}

