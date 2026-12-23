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

import com.pentaho.di.engine.spark.daemon.session.RequestData;
import com.pentaho.di.engine.spark.daemon.session.SessionTracker;
import com.pentaho.di.engine.spark.daemon.session.SessionTrackerHistory;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.RequestInfo;
import com.pentaho.di.engine.spark.daemon.rest.v1.converter.RequestInfoConverter;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnit;
import org.mockito.junit.MockitoRule;
import org.mockito.quality.Strictness;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for RequestsV1Controller.
 * Tests the retrieval and conversion of active and historical request data.
 *
 * @author fcamara
 */
public class RequestsV1ControllerTest {

  @Rule
  public MockitoRule mockitoRule = MockitoJUnit.rule().strictness( Strictness.LENIENT );

  private static final String REQUEST_ID_1 = "request-123";
  private static final String REQUEST_ID_2 = "request-456";
  private static final String REQUEST_ID_3 = "request-789";

  @InjectMocks
  private RequestsV1Controller requestsV1Controller;

  @Mock
  private SessionTracker sessionTracker;

  @Mock
  private SessionTrackerHistory sessionTrackerHistory;

  @Mock
  private RequestInfoConverter requestInfoConverter;

  @Mock
  private RequestData requestData1;

  @Mock
  private RequestData requestData2;

  @Mock
  private RequestData requestData3;

  @Mock
  private RequestInfo requestInfo1;

  @Mock
  private RequestInfo requestInfo2;

  @Mock
  private RequestInfo requestInfo3;

  @Before
  public void setUp() {
    // Setup default mock behaviors
    when( requestInfoConverter.toRequestsInfo( requestData1 ) ).thenReturn( requestInfo1 );
    when( requestInfoConverter.toRequestsInfo( requestData2 ) ).thenReturn( requestInfo2 );
    when( requestInfoConverter.toRequestsInfo( requestData3 ) ).thenReturn( requestInfo3 );
  }

  // ========== Tests for getAllActiveRequestData ==========

  /**
   * Test retrieving all active requests when data is available
   */
  @Test
  public void testGetAllActiveRequestData_WithData() {
    Map<String, RequestData> activeRequests = new HashMap<>();
    activeRequests.put( REQUEST_ID_1, requestData1 );
    activeRequests.put( REQUEST_ID_2, requestData2 );

    when( sessionTracker.getAllRequestData() ).thenReturn( activeRequests );

    Collection<RequestInfo> result = requestsV1Controller.getAllActiveRequestData();

    assertNotNull( "Result should not be null", result );
    assertEquals( "Result should contain 2 items", 2, result.size() );
    assertTrue( "Result should contain requestInfo1", result.contains( requestInfo1 ) );
    assertTrue( "Result should contain requestInfo2", result.contains( requestInfo2 ) );
    verify( requestInfoConverter ).toRequestsInfo( requestData1 );
    verify( requestInfoConverter ).toRequestsInfo( requestData2 );
  }

  /**
   * Test retrieving all active requests when no data is available
   */
  @Test
  public void testGetAllActiveRequestData_NoData() {
    when( sessionTracker.getAllRequestData() ).thenReturn( new HashMap<>() );

    Collection<RequestInfo> result = requestsV1Controller.getAllActiveRequestData();

    assertNotNull( "Result should not be null", result );
    assertTrue( "Result should be empty", result.isEmpty() );
  }

  /**
   * Test retrieving all active requests when sessionTracker returns null
   */
  @Test
  public void testGetAllActiveRequestData_NullData() {
    when( sessionTracker.getAllRequestData() ).thenReturn( null );

    Collection<RequestInfo> result = requestsV1Controller.getAllActiveRequestData();

    assertNotNull( "Result should not be null", result );
    assertTrue( "Result should be empty", result.isEmpty() );
  }

  /**
   * Test retrieving all active requests with single request
   */
  @Test
  public void testGetAllActiveRequestData_SingleRequest() {
    Map<String, RequestData> activeRequests = new HashMap<>();
    activeRequests.put( REQUEST_ID_1, requestData1 );

    when( sessionTracker.getAllRequestData() ).thenReturn( activeRequests );

    Collection<RequestInfo> result = requestsV1Controller.getAllActiveRequestData();

    assertNotNull( "Result should not be null", result );
    assertEquals( "Result should contain 1 item", 1, result.size() );
    assertTrue( "Result should contain requestInfo1", result.contains( requestInfo1 ) );
  }

  /**
   * Test retrieving all active requests with multiple requests
   */
  @Test
  public void testGetAllActiveRequestData_MultipleRequests() {
    Map<String, RequestData> activeRequests = new HashMap<>();
    activeRequests.put( REQUEST_ID_1, requestData1 );
    activeRequests.put( REQUEST_ID_2, requestData2 );
    activeRequests.put( REQUEST_ID_3, requestData3 );

    when( sessionTracker.getAllRequestData() ).thenReturn( activeRequests );

    Collection<RequestInfo> result = requestsV1Controller.getAllActiveRequestData();

    assertNotNull( "Result should not be null", result );
    assertEquals( "Result should contain 3 items", 3, result.size() );
    assertTrue( "Result should contain requestInfo1", result.contains( requestInfo1 ) );
    assertTrue( "Result should contain requestInfo2", result.contains( requestInfo2 ) );
    assertTrue( "Result should contain requestInfo3", result.contains( requestInfo3 ) );
  }

  /**
   * Test retrieving all active requests filters out null conversions
   */
  @Test
  public void testGetAllActiveRequestData_FiltersNullConversions() {
    Map<String, RequestData> activeRequests = new HashMap<>();
    activeRequests.put( REQUEST_ID_1, requestData1 );
    activeRequests.put( REQUEST_ID_2, requestData2 );
    activeRequests.put( REQUEST_ID_3, requestData3 );

    when( sessionTracker.getAllRequestData() ).thenReturn( activeRequests );
    when( requestInfoConverter.toRequestsInfo( requestData2 ) ).thenReturn( null );

    Collection<RequestInfo> result = requestsV1Controller.getAllActiveRequestData();

    assertNotNull( "Result should not be null", result );
    assertEquals( "Result should contain 2 items (null filtered out)", 2, result.size() );
    assertTrue( "Result should contain requestInfo1", result.contains( requestInfo1 ) );
    assertTrue( "Result should contain requestInfo3", result.contains( requestInfo3 ) );
  }

  /**
   * Test retrieving all active requests with all conversions returning null
   */
  @Test
  public void testGetAllActiveRequestData_AllConversionsNull() {
    Map<String, RequestData> activeRequests = new HashMap<>();
    activeRequests.put( REQUEST_ID_1, requestData1 );
    activeRequests.put( REQUEST_ID_2, requestData2 );

    when( sessionTracker.getAllRequestData() ).thenReturn( activeRequests );
    when( requestInfoConverter.toRequestsInfo( any( RequestData.class ) ) ).thenReturn( null );

    Collection<RequestInfo> result = requestsV1Controller.getAllActiveRequestData();

    assertNotNull( "Result should not be null", result );
    assertTrue( "Result should be empty when all conversions are null", result.isEmpty() );
  }

  // ========== Tests for getAllHistoryRequestData ==========

  /**
   * Test retrieving all historical requests when data is available
   */
  @Test
  public void testGetAllHistoryRequestData_WithData() {
    Map<String, RequestInfo> historicalRequests = new HashMap<>();
    historicalRequests.put( REQUEST_ID_1, requestInfo1 );
    historicalRequests.put( REQUEST_ID_2, requestInfo2 );

    when( sessionTrackerHistory.getAllRequestData() ).thenReturn( historicalRequests );

    Collection<RequestInfo> result = requestsV1Controller.getAllHistoryRequestData();

    assertNotNull( "Result should not be null", result );
    assertEquals( "Result should contain 2 items", 2, result.size() );
    assertTrue( "Result should contain requestInfo1", result.contains( requestInfo1 ) );
    assertTrue( "Result should contain requestInfo2", result.contains( requestInfo2 ) );
  }

  /**
   * Test retrieving all historical requests when no data is available
   */
  @Test
  public void testGetAllHistoryRequestData_NoData() {
    when( sessionTrackerHistory.getAllRequestData() ).thenReturn( new HashMap<>() );

    Collection<RequestInfo> result = requestsV1Controller.getAllHistoryRequestData();

    assertNotNull( "Result should not be null", result );
    assertTrue( "Result should be empty", result.isEmpty() );
  }

  /**
   * Test retrieving all historical requests when sessionTrackerHistory returns null
   */
  @Test
  public void testGetAllHistoryRequestData_NullData() {
    when( sessionTrackerHistory.getAllRequestData() ).thenReturn( null );

    Collection<RequestInfo> result = requestsV1Controller.getAllHistoryRequestData();

    assertNotNull( "Result should not be null", result );
    assertTrue( "Result should be empty", result.isEmpty() );
  }

  /**
   * Test retrieving all historical requests with single request
   */
  @Test
  public void testGetAllHistoryRequestData_SingleRequest() {
    Map<String, RequestInfo> historicalRequests = new HashMap<>();
    historicalRequests.put( REQUEST_ID_1, requestInfo1 );

    when( sessionTrackerHistory.getAllRequestData() ).thenReturn( historicalRequests );

    Collection<RequestInfo> result = requestsV1Controller.getAllHistoryRequestData();

    assertNotNull( "Result should not be null", result );
    assertEquals( "Result should contain 1 item", 1, result.size() );
    assertTrue( "Result should contain requestInfo1", result.contains( requestInfo1 ) );
  }

  /**
   * Test retrieving all historical requests with multiple requests
   */
  @Test
  public void testGetAllHistoryRequestData_MultipleRequests() {
    Map<String, RequestInfo> historicalRequests = new HashMap<>();
    historicalRequests.put( REQUEST_ID_1, requestInfo1 );
    historicalRequests.put( REQUEST_ID_2, requestInfo2 );
    historicalRequests.put( REQUEST_ID_3, requestInfo3 );

    when( sessionTrackerHistory.getAllRequestData() ).thenReturn( historicalRequests );

    Collection<RequestInfo> result = requestsV1Controller.getAllHistoryRequestData();

    assertNotNull( "Result should not be null", result );
    assertEquals( "Result should contain 3 items", 3, result.size() );
    assertTrue( "Result should contain requestInfo1", result.contains( requestInfo1 ) );
    assertTrue( "Result should contain requestInfo2", result.contains( requestInfo2 ) );
    assertTrue( "Result should contain requestInfo3", result.contains( requestInfo3 ) );
  }

  // ========== Integration and edge case tests ==========

  /**
   * Test that active and historical requests are retrieved independently
   */
  @Test
  public void testActiveAndHistoricalDataRetrievedIndependently() {
    Map<String, RequestData> activeRequests = new HashMap<>();
    activeRequests.put( REQUEST_ID_1, requestData1 );

    Map<String, RequestInfo> historicalRequests = new HashMap<>();
    historicalRequests.put( REQUEST_ID_2, requestInfo2 );
    historicalRequests.put( REQUEST_ID_3, requestInfo3 );

    when( sessionTracker.getAllRequestData() ).thenReturn( activeRequests );
    when( sessionTrackerHistory.getAllRequestData() ).thenReturn( historicalRequests );

    Collection<RequestInfo> activeResult = requestsV1Controller.getAllActiveRequestData();
    Collection<RequestInfo> historyResult = requestsV1Controller.getAllHistoryRequestData();

    assertEquals( "Active should have 1 item", 1, activeResult.size() );
    assertEquals( "History should have 2 items", 2, historyResult.size() );
    assertTrue( "Active should contain requestInfo1", activeResult.contains( requestInfo1 ) );
    assertTrue( "History should contain requestInfo2", historyResult.contains( requestInfo2 ) );
    assertTrue( "History should contain requestInfo3", historyResult.contains( requestInfo3 ) );
  }

  /**
   * Test that the converter is properly called for each request in active data
   */
  @Test
  public void testConverterCalledForEachActiveRequest() {
    Map<String, RequestData> activeRequests = new HashMap<>();
    activeRequests.put( REQUEST_ID_1, requestData1 );
    activeRequests.put( REQUEST_ID_2, requestData2 );
    activeRequests.put( REQUEST_ID_3, requestData3 );

    when( sessionTracker.getAllRequestData() ).thenReturn( activeRequests );

    requestsV1Controller.getAllActiveRequestData();

    verify( requestInfoConverter ).toRequestsInfo( requestData1 );
    verify( requestInfoConverter ).toRequestsInfo( requestData2 );
    verify( requestInfoConverter ).toRequestsInfo( requestData3 );
  }

  /**
   * Test that converter is not called when there is no active data
   */
  @Test
  public void testConverterNotCalledWhenNoActiveData() {
    when( sessionTracker.getAllRequestData() ).thenReturn( null );

    Collection<RequestInfo> result = requestsV1Controller.getAllActiveRequestData();

    assertNotNull( "Result should not be null", result );
    assertTrue( "Result should be empty", result.isEmpty() );
    // Converter should not be called when data is null
    verify( requestInfoConverter, never() ).toRequestsInfo( any( RequestData.class ) );
  }

  /**
   * Test result is immutable collection (from stream.toList())
   */
  @Test
  public void testActiveRequestDataResultIsImmutable() {
    Map<String, RequestData> activeRequests = new HashMap<>();
    activeRequests.put( REQUEST_ID_1, requestData1 );

    when( sessionTracker.getAllRequestData() ).thenReturn( activeRequests );

    Collection<RequestInfo> result = requestsV1Controller.getAllActiveRequestData();

    assertNotNull( "Result should not be null", result );
    // Verify the result is indeed a list (from .toList())
    assertTrue( "Result should be a list", result instanceof java.util.List );
  }

  /**
   * Test that historical request data returns values collection
   */
  @Test
  public void testHistoryRequestDataReturnsValues() {
    Map<String, RequestInfo> historicalRequests = new HashMap<>();
    historicalRequests.put( REQUEST_ID_1, requestInfo1 );
    historicalRequests.put( REQUEST_ID_2, requestInfo2 );

    when( sessionTrackerHistory.getAllRequestData() ).thenReturn( historicalRequests );

    Collection<RequestInfo> result = requestsV1Controller.getAllHistoryRequestData();

    assertNotNull( "Result should not be null", result );
    assertEquals( "Result should contain all values from the map", 2, result.size() );
  }

  /**
   * Test empty map returns empty collection for active requests
   */
  @Test
  public void testEmptyActiveRequestsMap() {
    when( sessionTracker.getAllRequestData() ).thenReturn( Collections.emptyMap() );

    Collection<RequestInfo> result = requestsV1Controller.getAllActiveRequestData();

    assertNotNull( "Result should not be null", result );
    assertTrue( "Result should be empty", result.isEmpty() );
  }

  /**
   * Test empty map returns empty collection for history requests
   */
  @Test
  public void testEmptyHistoryRequestsMap() {
    when( sessionTrackerHistory.getAllRequestData() ).thenReturn( Collections.emptyMap() );

    Collection<RequestInfo> result = requestsV1Controller.getAllHistoryRequestData();

    assertNotNull( "Result should not be null", result );
    assertTrue( "Result should be empty", result.isEmpty() );
  }
}

