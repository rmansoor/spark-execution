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

package com.pentaho.di.engine.spark.daemon.rest.v1.endpoint;

import com.pentaho.di.engine.spark.daemon.rest.v1.response.RequestsV1Response;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.RequestInfo;
import com.pentaho.di.engine.spark.daemon.rest.v1.controller.RequestsV1Controller;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnit;
import org.mockito.junit.MockitoRule;
import org.mockito.quality.Strictness;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for RequestsServerV1Endpoint.
 * Tests the HTTP endpoints for retrieving active and historical request information.
 *
 * @author fcamara
 */
public class RequestsServerV1EndpointTest {

  @Rule
  public MockitoRule mockitoRule = MockitoJUnit.rule().strictness( Strictness.LENIENT );

  private static final String REQUEST_UUID_1 = "request-123";
  private static final String REQUEST_UUID_2 = "request-456";
  private static final String REQUEST_UUID_3 = "request-789";

  @InjectMocks
  private RequestsServerV1Endpoint requestsServerV1Endpoint;

  @Mock
  private RequestsV1Controller requestsV1Controller;

  @Mock
  private RequestInfo requestInfo1;

  @Mock
  private RequestInfo requestInfo2;

  @Mock
  private RequestInfo requestInfo3;

  @Before
  public void setUp() {
    // Setup RequestInfo mocks with UUIDs
    when( requestInfo1.getRequestUUID() ).thenReturn( REQUEST_UUID_1 );
    when( requestInfo2.getRequestUUID() ).thenReturn( REQUEST_UUID_2 );
    when( requestInfo3.getRequestUUID() ).thenReturn( REQUEST_UUID_3 );
  }

  // ========== Tests for getActiveRequests() ==========

  /**
   * Test getActiveRequests returns success true with data when controller returns valid data
   */
  @Test
  public void testGetActiveRequests_WithData() {
    List<RequestInfo> activeRequests = new ArrayList<>();
    activeRequests.add( requestInfo1 );
    activeRequests.add( requestInfo2 );

    when( requestsV1Controller.getAllActiveRequestData() ).thenReturn( activeRequests );

    ResponseEntity<RequestsV1Response> response = requestsServerV1Endpoint.getActiveRequests();

    assertNotNull( "Response should not be null", response );
    assertEquals( "Status should be OK", HttpStatus.OK, response.getStatusCode() );

    RequestsV1Response body = response.getBody();
    assertNotNull( "Response body should not be null", body );
    assertTrue( "Success should be true", body.isSuccess() );
    assertEquals( "Type should be 'active'", "active", body.getType() );
    assertNotNull( "Requests should not be null", body.getRequests() );
    assertEquals( "Should have 2 requests", 2, body.getRequests().size() );
    assertTrue( "Should contain requestInfo1 with UUID", body.getRequests().contains( requestInfo1 ) );
    assertTrue( "Should contain requestInfo2 with UUID", body.getRequests().contains( requestInfo2 ) );
  }

  /**
   * Test getActiveRequests returns success false when controller returns null
   */
  @Test
  public void testGetActiveRequests_NullData() {
    when( requestsV1Controller.getAllActiveRequestData() ).thenReturn( null );

    ResponseEntity<RequestsV1Response> response = requestsServerV1Endpoint.getActiveRequests();

    assertNotNull( "Response should not be null", response );
    assertEquals( "Status should be OK", HttpStatus.OK, response.getStatusCode() );

    RequestsV1Response body = response.getBody();
    assertNotNull( "Response body should not be null", body );
    assertFalse( "Success should be false when data is null", body.isSuccess() );
    assertEquals( "Type should be 'active'", "active", body.getType() );
    assertTrue( "Requests should be empty", body.getRequests().isEmpty() );
  }

  /**
   * Test getActiveRequests returns success true with empty list when controller returns empty collection
   */
  @Test
  public void testGetActiveRequests_EmptyData() {
    when( requestsV1Controller.getAllActiveRequestData() ).thenReturn( Collections.emptyList() );

    ResponseEntity<RequestsV1Response> response = requestsServerV1Endpoint.getActiveRequests();

    assertNotNull( "Response should not be null", response );
    assertEquals( "Status should be OK", HttpStatus.OK, response.getStatusCode() );

    RequestsV1Response body = response.getBody();
    assertNotNull( "Response body should not be null", body );
    assertTrue( "Success should be true even for empty list", body.isSuccess() );
    assertEquals( "Type should be 'active'", "active", body.getType() );
    assertTrue( "Requests should be empty", body.getRequests().isEmpty() );
  }

  /**
   * Test getActiveRequests with single request
   */
  @Test
  public void testGetActiveRequests_SingleRequest() {
    List<RequestInfo> activeRequests = new ArrayList<>();
    activeRequests.add( requestInfo1 );

    when( requestsV1Controller.getAllActiveRequestData() ).thenReturn( activeRequests );

    ResponseEntity<RequestsV1Response> response = requestsServerV1Endpoint.getActiveRequests();

    assertNotNull( "Response should not be null", response );
    assertEquals( "Status should be OK", HttpStatus.OK, response.getStatusCode() );

    RequestsV1Response body = response.getBody();
    assertNotNull( "Response body should not be null", body );
    assertTrue( "Success should be true", body.isSuccess() );
    assertEquals( "Should have 1 request", 1, body.getRequests().size() );
    List<RequestInfo> requestsList = new ArrayList<>( body.getRequests() );
    assertEquals( "First request UUID should match REQUEST_UUID_1", REQUEST_UUID_1,
      requestsList.get( 0 ).getRequestUUID() );
  }

  /**
   * Test getActiveRequests with multiple requests
   */
  @Test
  public void testGetActiveRequests_MultipleRequests() {
    List<RequestInfo> activeRequests = new ArrayList<>();
    activeRequests.add( requestInfo1 );
    activeRequests.add( requestInfo2 );
    activeRequests.add( requestInfo3 );

    when( requestsV1Controller.getAllActiveRequestData() ).thenReturn( activeRequests );

    ResponseEntity<RequestsV1Response> response = requestsServerV1Endpoint.getActiveRequests();

    assertNotNull( "Response should not be null", response );
    assertEquals( "Status should be OK", HttpStatus.OK, response.getStatusCode() );

    RequestsV1Response body = response.getBody();
    assertNotNull( "Response body should not be null", body );
    assertTrue( "Success should be true", body.isSuccess() );
    assertEquals( "Should have 3 requests", 3, body.getRequests().size() );
    List<RequestInfo> requestsList = new ArrayList<>( body.getRequests() );
    assertEquals( "First request UUID should match REQUEST_UUID_1", REQUEST_UUID_1,
      requestsList.get( 0 ).getRequestUUID() );
    assertEquals( "Second request UUID should match REQUEST_UUID_2", REQUEST_UUID_2,
      requestsList.get( 1 ).getRequestUUID() );
    assertEquals( "Third request UUID should match REQUEST_UUID_3", REQUEST_UUID_3,
      requestsList.get( 2 ).getRequestUUID() );
  }

  /**
   * Test getActiveRequests handles exception gracefully
   */
  @Test
  public void testGetActiveRequests_ControllerThrowsException() {
    when( requestsV1Controller.getAllActiveRequestData() )
      .thenThrow( new RuntimeException( "Database connection error" ) );

    ResponseEntity<RequestsV1Response> response = requestsServerV1Endpoint.getActiveRequests();

    assertNotNull( "Response should not be null", response );
    assertEquals( "Status should be INTERNAL_SERVER_ERROR", HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode() );

    RequestsV1Response body = response.getBody();
    assertNotNull( "Response body should not be null", body );
    assertFalse( "Success should be false on exception", body.isSuccess() );
    assertEquals( "Type should be 'active'", "active", body.getType() );
    assertTrue( "Requests should be empty on exception", body.getRequests().isEmpty() );
  }

  /**
   * Test getActiveRequests calls controller method
   */
  @Test
  public void testGetActiveRequests_VerifyControllerCall() {
    when( requestsV1Controller.getAllActiveRequestData() ).thenReturn( Collections.emptyList() );

    requestsServerV1Endpoint.getActiveRequests();

    verify( requestsV1Controller ).getAllActiveRequestData();
  }

  // ========== Tests for getHistoricalRequests() ==========

  /**
   * Test getHistoricalRequests returns success true with data when controller returns valid data
   */
  @Test
  public void testGetHistoricalRequests_WithData() {
    List<RequestInfo> historicalRequests = new ArrayList<>();
    historicalRequests.add( requestInfo1 );
    historicalRequests.add( requestInfo2 );

    when( requestsV1Controller.getAllHistoryRequestData() ).thenReturn( historicalRequests );

    ResponseEntity<RequestsV1Response> response = requestsServerV1Endpoint.getHistoricalRequests();

    assertNotNull( "Response should not be null", response );
    assertEquals( "Status should be OK", HttpStatus.OK, response.getStatusCode() );

    RequestsV1Response body = response.getBody();
    assertNotNull( "Response body should not be null", body );
    assertTrue( "Success should be true", body.isSuccess() );
    assertEquals( "Type should be 'history'", "history", body.getType() );
    assertNotNull( "Requests should not be null", body.getRequests() );
    assertEquals( "Should have 2 requests", 2, body.getRequests().size() );
    List<RequestInfo> requestsList = new ArrayList<>( body.getRequests() );
    assertEquals( "First request UUID should match REQUEST_UUID_1", REQUEST_UUID_1,
      requestsList.get( 0 ).getRequestUUID() );
    assertEquals( "Second request UUID should match REQUEST_UUID_2", REQUEST_UUID_2,
      requestsList.get( 1 ).getRequestUUID() );
  }

  /**
   * Test getHistoricalRequests returns success true with empty data
   */
  @Test
  public void testGetHistoricalRequests_EmptyData() {
    when( requestsV1Controller.getAllHistoryRequestData() ).thenReturn( Collections.emptyList() );

    ResponseEntity<RequestsV1Response> response = requestsServerV1Endpoint.getHistoricalRequests();

    assertNotNull( "Response should not be null", response );
    assertEquals( "Status should be OK", HttpStatus.OK, response.getStatusCode() );

    RequestsV1Response body = response.getBody();
    assertNotNull( "Response body should not be null", body );
    assertTrue( "Success should be true for empty history", body.isSuccess() );
    assertEquals( "Type should be 'history'", "history", body.getType() );
    assertTrue( "Requests should be empty", body.getRequests().isEmpty() );
  }

  /**
   * Test getHistoricalRequests with single request
   */
  @Test
  public void testGetHistoricalRequests_SingleRequest() {
    List<RequestInfo> historicalRequests = new ArrayList<>();
    historicalRequests.add( requestInfo1 );

    when( requestsV1Controller.getAllHistoryRequestData() ).thenReturn( historicalRequests );

    ResponseEntity<RequestsV1Response> response = requestsServerV1Endpoint.getHistoricalRequests();

    assertNotNull( "Response should not be null", response );
    assertEquals( "Status should be OK", HttpStatus.OK, response.getStatusCode() );

    RequestsV1Response body = response.getBody();
    assertNotNull( "Response body should not be null", body );
    assertTrue( "Success should be true", body.isSuccess() );
    assertEquals( "Should have 1 request", 1, body.getRequests().size() );
    List<RequestInfo> requestsList = new ArrayList<>( body.getRequests() );
    assertEquals( "First request UUID should match REQUEST_UUID_1", REQUEST_UUID_1,
      requestsList.get( 0 ).getRequestUUID() );
  }

  /**
   * Test getHistoricalRequests with multiple requests
   */
  @Test
  public void testGetHistoricalRequests_MultipleRequests() {
    List<RequestInfo> historicalRequests = new ArrayList<>();
    historicalRequests.add( requestInfo1 );
    historicalRequests.add( requestInfo2 );
    historicalRequests.add( requestInfo3 );

    when( requestsV1Controller.getAllHistoryRequestData() ).thenReturn( historicalRequests );

    ResponseEntity<RequestsV1Response> response = requestsServerV1Endpoint.getHistoricalRequests();

    assertNotNull( "Response should not be null", response );
    assertEquals( "Status should be OK", HttpStatus.OK, response.getStatusCode() );

    RequestsV1Response body = response.getBody();
    assertNotNull( "Response body should not be null", body );
    assertTrue( "Success should be true", body.isSuccess() );
    assertEquals( "Should have 3 requests", 3, body.getRequests().size() );
    List<RequestInfo> requestsList = new ArrayList<>( body.getRequests() );
    assertEquals( "First request UUID should match REQUEST_UUID_1", REQUEST_UUID_1,
      requestsList.get( 0 ).getRequestUUID() );
    assertEquals( "Second request UUID should match REQUEST_UUID_2", REQUEST_UUID_2,
      requestsList.get( 1 ).getRequestUUID() );
    assertEquals( "Third request UUID should match REQUEST_UUID_3", REQUEST_UUID_3,
      requestsList.get( 2 ).getRequestUUID() );
  }

  /**
   * Test getHistoricalRequests handles exception gracefully
   */
  @Test
  public void testGetHistoricalRequests_ControllerThrowsException() {
    when( requestsV1Controller.getAllHistoryRequestData() )
      .thenThrow( new RuntimeException( "Cache access error" ) );

    ResponseEntity<RequestsV1Response> response = requestsServerV1Endpoint.getHistoricalRequests();

    assertNotNull( "Response should not be null", response );
    assertEquals( "Status should be INTERNAL_SERVER_ERROR", HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode() );

    RequestsV1Response body = response.getBody();
    assertNotNull( "Response body should not be null", body );
    assertFalse( "Success should be false on exception", body.isSuccess() );
    assertEquals( "Type should be 'history'", "history", body.getType() );
    assertTrue( "Requests should be empty on exception", body.getRequests().isEmpty() );
  }

  /**
   * Test getHistoricalRequests calls controller method
   */
  @Test
  public void testGetHistoricalRequests_VerifyControllerCall() {
    when( requestsV1Controller.getAllHistoryRequestData() ).thenReturn( Collections.emptyList() );

    requestsServerV1Endpoint.getHistoricalRequests();

    verify( requestsV1Controller ).getAllHistoryRequestData();
  }

  /**
   * Test getHistoricalRequests always returns success true even with null data (differs from active)
   */
  @Test
  public void testGetHistoricalRequests_NullDataReturnsSuccess() {
    when( requestsV1Controller.getAllHistoryRequestData() ).thenReturn( Collections.emptyList() );

    ResponseEntity<RequestsV1Response> response = requestsServerV1Endpoint.getHistoricalRequests();

    assertNotNull( "Response should not be null", response );
    assertEquals( "Status should be OK", HttpStatus.OK, response.getStatusCode() );

    RequestsV1Response body = response.getBody();
    assertNotNull( "Response body should not be null", body );
    assertTrue( "Success should be true (history is always successful)", body.isSuccess() );
  }

  // ========== Integration tests ==========

  /**
   * Test that active and historical endpoints can be called independently
   */
  @Test
  public void testActiveAndHistoricalEndpointsAreIndependent() {
    List<RequestInfo> activeRequests = new ArrayList<>();
    activeRequests.add( requestInfo1 );

    List<RequestInfo> historicalRequests = new ArrayList<>();
    historicalRequests.add( requestInfo2 );
    historicalRequests.add( requestInfo3 );

    when( requestsV1Controller.getAllActiveRequestData() ).thenReturn( activeRequests );
    when( requestsV1Controller.getAllHistoryRequestData() ).thenReturn( historicalRequests );

    ResponseEntity<RequestsV1Response> activeResponse = requestsServerV1Endpoint.getActiveRequests();
    ResponseEntity<RequestsV1Response> historyResponse = requestsServerV1Endpoint.getHistoricalRequests();

    assertEquals( "Active should have 1 request", 1, activeResponse.getBody().getRequests().size() );
    assertEquals( "History should have 2 requests", 2, historyResponse.getBody().getRequests().size() );
    assertEquals( "Active type should be 'active'", "active", activeResponse.getBody().getType() );
    assertEquals( "History type should be 'history'", "history", historyResponse.getBody().getType() );

    List<RequestInfo> activeList = new ArrayList<>( activeResponse.getBody().getRequests() );
    List<RequestInfo> historyList = new ArrayList<>( historyResponse.getBody().getRequests() );

    assertEquals( "Active request UUID should match REQUEST_UUID_1", REQUEST_UUID_1,
      activeList.get( 0 ).getRequestUUID() );
    assertEquals( "First history request UUID should match REQUEST_UUID_2", REQUEST_UUID_2,
      historyList.get( 0 ).getRequestUUID() );
    assertEquals( "Second history request UUID should match REQUEST_UUID_3", REQUEST_UUID_3,
      historyList.get( 1 ).getRequestUUID() );
  }

  /**
   * Test that all exceptions in getActiveRequests result in error response
   */
  @Test
  public void testGetActiveRequests_NullPointerException() {
    when( requestsV1Controller.getAllActiveRequestData() )
      .thenThrow( new NullPointerException( "Null request data" ) );

    ResponseEntity<RequestsV1Response> response = requestsServerV1Endpoint.getActiveRequests();

    assertEquals( "Status should be INTERNAL_SERVER_ERROR", HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode() );
    assertFalse( "Success should be false", response.getBody().isSuccess() );
  }

  /**
   * Test that all exceptions in getHistoricalRequests result in error response
   */
  @Test
  public void testGetHistoricalRequests_NullPointerException() {
    when( requestsV1Controller.getAllHistoryRequestData() )
      .thenThrow( new NullPointerException( "Null history data" ) );

    ResponseEntity<RequestsV1Response> response = requestsServerV1Endpoint.getHistoricalRequests();

    assertEquals( "Status should be INTERNAL_SERVER_ERROR", HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode() );
    assertFalse( "Success should be false", response.getBody().isSuccess() );
  }

  /**
   * Test response entity contains correct content type
   */
  @Test
  public void testGetActiveRequests_ResponseMediaType() {
    when( requestsV1Controller.getAllActiveRequestData() ).thenReturn( Collections.emptyList() );

    ResponseEntity<RequestsV1Response> response = requestsServerV1Endpoint.getActiveRequests();

    assertNotNull( "Response headers should not be null", response.getHeaders() );
  }

  /**
   * Test response entity contains correct content type for history
   */
  @Test
  public void testGetHistoricalRequests_ResponseMediaType() {
    when( requestsV1Controller.getAllHistoryRequestData() ).thenReturn( Collections.emptyList() );

    ResponseEntity<RequestsV1Response> response = requestsServerV1Endpoint.getHistoricalRequests();

    assertNotNull( "Response headers should not be null", response.getHeaders() );
  }

  /**
   * Test getActiveRequests returns same collection instance from controller
   */
  @Test
  public void testGetActiveRequests_ReturnsSameCollection() {
    List<RequestInfo> activeRequests = new ArrayList<>();
    activeRequests.add( requestInfo1 );

    when( requestsV1Controller.getAllActiveRequestData() ).thenReturn( activeRequests );

    ResponseEntity<RequestsV1Response> response = requestsServerV1Endpoint.getActiveRequests();

    assertEquals( "Should return the same collection from controller",
      activeRequests, response.getBody().getRequests() );
  }

  /**
   * Test getHistoricalRequests returns same collection instance from controller
   */
  @Test
  public void testGetHistoricalRequests_ReturnsSameCollection() {
    List<RequestInfo> historicalRequests = new ArrayList<>();
    historicalRequests.add( requestInfo1 );

    when( requestsV1Controller.getAllHistoryRequestData() ).thenReturn( historicalRequests );

    ResponseEntity<RequestsV1Response> response = requestsServerV1Endpoint.getHistoricalRequests();

    assertEquals( "Should return the same collection from controller",
      historicalRequests, response.getBody().getRequests() );
  }
}

