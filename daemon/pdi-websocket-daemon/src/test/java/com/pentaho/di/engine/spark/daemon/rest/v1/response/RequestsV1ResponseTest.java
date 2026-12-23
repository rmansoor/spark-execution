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

package com.pentaho.di.engine.spark.daemon.rest.v1.response;

import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collection;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class RequestsV1ResponseTest {

  private RequestsV1Response response;

  @Before
  public void setUp() {
    response = new RequestsV1Response();
  }

  @Test
  public void testDefaultConstructor() {
    assertFalse( response.isSuccess() );
    assertNull( response.getType() );
    assertNull( response.getRequests() );
  }

  @Test
  public void testConstructorWithParameters() {
    Collection<RequestInfo> requests = new ArrayList<>();
    RequestInfo requestInfo = new RequestInfo();
    requests.add( requestInfo );

    response = new RequestsV1Response( true, "active", requests );

    assertTrue( response.isSuccess() );
    assertEquals( "active", response.getType() );
    assertEquals( requests, response.getRequests() );
  }

  @Test
  public void testConstructorWithNullRequests() {
    response = new RequestsV1Response( true, "history", null );

    assertTrue( response.isSuccess() );
    assertEquals( "history", response.getType() );
    assertNull( response.getRequests() );
  }

  @Test
  public void testConstructorWithEmptyRequests() {
    Collection<RequestInfo> requests = new ArrayList<>();

    response = new RequestsV1Response( false, "active", requests );

    assertFalse( response.isSuccess() );
    assertEquals( "active", response.getType() );
    assertNotNull( response.getRequests() );
    assertTrue( response.getRequests().isEmpty() );
  }

  @Test
  public void testSetAndGetSuccess() {
    response.setSuccess( true );
    assertTrue( response.isSuccess() );

    response.setSuccess( false );
    assertFalse( response.isSuccess() );
  }

  @Test
  public void testSetAndGetType() {
    String type = "active";
    response.setType( type );

    assertEquals( type, response.getType() );
  }

  @Test
  public void testSetAndGetRequests() {
    Collection<RequestInfo> requests = new ArrayList<>();
    RequestInfo requestInfo = new RequestInfo();
    requests.add( requestInfo );

    response.setRequests( requests );

    assertEquals( requests, response.getRequests() );
    assertEquals( 1, response.getRequests().size() );
  }

  @Test
  public void testGetVersion() {
    assertEquals( "1.0.0", response.getVersion() );
  }

  @Test
  public void testVersionIsConstant() {
    RequestsV1Response response1 = new RequestsV1Response();
    RequestsV1Response response2 = new RequestsV1Response();

    assertEquals( response1.getVersion(), response2.getVersion() );
  }

  @Test
  public void testToString() {
    response.setSuccess( true );
    response.setType( "active" );

    String result = response.toString();
    assertTrue( result.contains( "success=true" ) );
    assertTrue( result.contains( "type='active'" ) );
    assertTrue( result.contains( "requests=" ) );
  }

  @Test
  public void testToStringWithRequests() {
    Collection<RequestInfo> requests = new ArrayList<>();
    RequestInfo requestInfo = new RequestInfo();
    requestInfo.setRequestUUID( "req-123" );
    requests.add( requestInfo );

    response = new RequestsV1Response( true, "history", requests );

    String result = response.toString();
    assertTrue( result.contains( "RequestsV1Response" ) );
    assertTrue( result.contains( "success=true" ) );
    assertTrue( result.contains( "type='history'" ) );
  }

  @Test
  public void testMultipleRequestsInResponse() {
    Collection<RequestInfo> requests = new ArrayList<>();

    RequestInfo request1 = new RequestInfo();
    request1.setRequestUUID( "req-1" );

    RequestInfo request2 = new RequestInfo();
    request2.setRequestUUID( "req-2" );

    RequestInfo request3 = new RequestInfo();
    request3.setRequestUUID( "req-3" );

    requests.add( request1 );
    requests.add( request2 );
    requests.add( request3 );

    response = new RequestsV1Response( true, "active", requests );

    assertEquals( 3, response.getRequests().size() );
    assertTrue( response.getRequests().contains( request1 ) );
    assertTrue( response.getRequests().contains( request2 ) );
    assertTrue( response.getRequests().contains( request3 ) );
  }

  @Test
  public void testActiveTypeResponse() {
    Collection<RequestInfo> requests = new ArrayList<>();
    response = new RequestsV1Response( true, "active", requests );

    assertEquals( "active", response.getType() );
    assertTrue( response.isSuccess() );
  }

  @Test
  public void testHistoryTypeResponse() {
    Collection<RequestInfo> requests = new ArrayList<>();
    response = new RequestsV1Response( true, "history", requests );

    assertEquals( "history", response.getType() );
    assertTrue( response.isSuccess() );
  }

  @Test
  public void testFailedResponse() {
    response = new RequestsV1Response( false, "active", new ArrayList<>() );

    assertFalse( response.isSuccess() );
    assertEquals( "active", response.getType() );
  }

  @Test
  public void testResponseWithNullType() {
    Collection<RequestInfo> requests = new ArrayList<>();
    response = new RequestsV1Response( true, null, requests );

    assertTrue( response.isSuccess() );
    assertNull( response.getType() );
    assertNotNull( response.getRequests() );
  }

  @Test
  public void testResponseWithComplexRequestInfo() {
    Collection<RequestInfo> requests = new ArrayList<>();

    SessionInfo clientSession = new SessionInfo( "client-session" );
    SessionInfo driverSession = new SessionInfo( "driver-session" );
    CloseReasonInfo closeReason = new CloseReasonInfo( 1000, "Normal" );
    EndpointInfo clientEndpoint = new EndpointInfo( clientSession, closeReason );
    EndpointInfo driverEndpoint = new EndpointInfo( driverSession, closeReason );
    SparkAppInfo sparkApp = new SparkAppInfo( "app-123", new SparkAppInfo.State() );

    RequestInfo requestInfo = new RequestInfo( "req-uuid", clientEndpoint, driverEndpoint, sparkApp );
    requests.add( requestInfo );

    response = new RequestsV1Response( true, "active", requests );

    assertEquals( 1, response.getRequests().size() );
    RequestInfo retrieved = (RequestInfo) response.getRequests().iterator().next();
    assertEquals( "req-uuid", retrieved.getRequestUUID() );
  }

  @Test
  public void testVersionIsAlways100() {
    RequestsV1Response response1 = new RequestsV1Response( true, "active", new ArrayList<>() );
    RequestsV1Response response2 = new RequestsV1Response( false, "history", null );
    RequestsV1Response response3 = new RequestsV1Response();

    assertEquals( "1.0.0", response1.getVersion() );
    assertEquals( "1.0.0", response2.getVersion() );
    assertEquals( "1.0.0", response3.getVersion() );
  }

  @Test
  public void testSetRequestsMultipleTimes() {
    Collection<RequestInfo> requests1 = new ArrayList<>();
    requests1.add( new RequestInfo() );

    Collection<RequestInfo> requests2 = new ArrayList<>();
    requests2.add( new RequestInfo() );
    requests2.add( new RequestInfo() );

    response.setRequests( requests1 );
    assertEquals( 1, response.getRequests().size() );

    response.setRequests( requests2 );
    assertEquals( 2, response.getRequests().size() );
  }
}

