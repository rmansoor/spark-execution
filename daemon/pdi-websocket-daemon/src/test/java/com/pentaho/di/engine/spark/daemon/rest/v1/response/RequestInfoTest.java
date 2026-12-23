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

import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class RequestInfoTest {

  private RequestInfo requestInfo;
  private SessionInfo clientSession;
  private SessionInfo driverSession;
  private CloseReasonInfo closeReason;
  private SparkAppInfo sparkAppInfo;

  @Before
  public void setUp() {
    requestInfo = new RequestInfo();
    clientSession = new SessionInfo( "client-session-123" );
    driverSession = new SessionInfo( "driver-session-456" );
    closeReason = new CloseReasonInfo( 1000, "Normal" );
    sparkAppInfo = new SparkAppInfo( "app-789", new SparkAppInfo.State() );
  }

  @Test
  public void testDefaultConstructor() {
    assertNull( requestInfo.getRequestUUID() );
    assertNotNull( requestInfo.getEndpoints() );
    assertEquals( 0, requestInfo.getEndpoints().size() );
    assertNull( requestInfo.getSparkApp() );
    assertNotNull( requestInfo.getSparkConfig() );
    assertEquals( 0, requestInfo.getSparkConfig().size() );
  }

  @Test
  public void testConstructorWithParameters() {
    EndpointInfo clientEndpoint = new EndpointInfo( clientSession, closeReason );
    EndpointInfo driverEndpoint = new EndpointInfo( driverSession, closeReason );
    String requestUUID = "req-uuid-123";

    requestInfo = new RequestInfo( requestUUID, clientEndpoint, driverEndpoint, sparkAppInfo );

    assertEquals( requestUUID, requestInfo.getRequestUUID() );
    assertEquals( 2, requestInfo.getEndpoints().size() );
    assertTrue( requestInfo.getEndpoints().containsKey( "client" ) );
    assertTrue( requestInfo.getEndpoints().containsKey( "driver" ) );
    assertEquals( clientEndpoint, requestInfo.getEndpoints().get( "client" ) );
    assertEquals( driverEndpoint, requestInfo.getEndpoints().get( "driver" ) );
    assertEquals( sparkAppInfo, requestInfo.getSparkApp() );
  }

  @Test
  public void testConstructorWithNullEndpoints() {
    String requestUUID = "req-uuid-123";

    requestInfo = new RequestInfo( requestUUID, null, null, sparkAppInfo );

    assertEquals( requestUUID, requestInfo.getRequestUUID() );
    assertEquals( 0, requestInfo.getEndpoints().size() );
    assertEquals( sparkAppInfo, requestInfo.getSparkApp() );
  }

  @Test
  public void testConstructorWithOnlyClientEndpoint() {
    EndpointInfo clientEndpoint = new EndpointInfo( clientSession, closeReason );
    String requestUUID = "req-uuid-123";

    requestInfo = new RequestInfo( requestUUID, clientEndpoint, null, sparkAppInfo );

    assertEquals( requestUUID, requestInfo.getRequestUUID() );
    assertEquals( 1, requestInfo.getEndpoints().size() );
    assertTrue( requestInfo.getEndpoints().containsKey( "client" ) );
    assertFalse( requestInfo.getEndpoints().containsKey( "driver" ) );
  }

  @Test
  public void testConstructorWithOnlyDriverEndpoint() {
    EndpointInfo driverEndpoint = new EndpointInfo( driverSession, closeReason );
    String requestUUID = "req-uuid-123";

    requestInfo = new RequestInfo( requestUUID, null, driverEndpoint, sparkAppInfo );

    assertEquals( requestUUID, requestInfo.getRequestUUID() );
    assertEquals( 1, requestInfo.getEndpoints().size() );
    assertTrue( requestInfo.getEndpoints().containsKey( "driver" ) );
    assertFalse( requestInfo.getEndpoints().containsKey( "client" ) );
  }

  @Test
  public void testSetAndGetRequestUUID() {
    String uuid = "new-uuid-999";
    requestInfo.setRequestUUID( uuid );

    assertEquals( uuid, requestInfo.getRequestUUID() );
  }

  @Test
  public void testSetAndGetEndpoints() {
    Map<String, EndpointInfo> endpoints = new HashMap<>();
    EndpointInfo endpoint = new EndpointInfo( clientSession, closeReason );
    endpoints.put( "test", endpoint );

    requestInfo.setEndpoints( endpoints );

    assertEquals( endpoints, requestInfo.getEndpoints() );
  }

  @Test
  public void testSetAndGetSparkApp() {
    requestInfo.setSparkApp( sparkAppInfo );

    assertEquals( sparkAppInfo, requestInfo.getSparkApp() );
  }

  @Test
  public void testSetAndGetSparkConfig() {
    Map<String, String> config = new HashMap<>();
    config.put( "spark.executor.cores", "4" );
    config.put( "spark.executor.memory", "2g" );

    requestInfo.setSparkConfig( config );

    assertEquals( config, requestInfo.getSparkConfig() );
    assertEquals( "4", requestInfo.getSparkConfig().get( "spark.executor.cores" ) );
    assertEquals( "2g", requestInfo.getSparkConfig().get( "spark.executor.memory" ) );
  }

  @Test
  public void testToString() {
    String uuid = "req-uuid-123";
    requestInfo.setRequestUUID( uuid );
    requestInfo.setSparkApp( sparkAppInfo );

    String result = requestInfo.toString();
    assertTrue( result.contains( "requestUUID=" ) );
    assertTrue( result.contains( "sparkApp=" ) );
  }

  @Test
  public void testEqualsWithSameObject() {
    requestInfo = new RequestInfo( "req-123", null, null, sparkAppInfo );
    assertTrue( requestInfo.equals( requestInfo ) );
  }

  @Test
  public void testEqualsWithNull() {
    requestInfo = new RequestInfo( "req-123", null, null, sparkAppInfo );
    assertFalse( requestInfo.equals( null ) );
  }

  @Test
  public void testEqualsWithDifferentClass() {
    requestInfo = new RequestInfo( "req-123", null, null, sparkAppInfo );
    assertFalse( requestInfo.equals( "different" ) );
  }

  @Test
  public void testEqualsWithSameValues() {
    EndpointInfo clientEndpoint1 = new EndpointInfo( clientSession, closeReason );
    EndpointInfo driverEndpoint1 = new EndpointInfo( driverSession, closeReason );
    EndpointInfo clientEndpoint2 = new EndpointInfo(
      new SessionInfo( "client-session-123" ),
      new CloseReasonInfo( 1000, "Normal" )
    );
    EndpointInfo driverEndpoint2 = new EndpointInfo(
      new SessionInfo( "driver-session-456" ),
      new CloseReasonInfo( 1000, "Normal" )
    );
    SparkAppInfo sparkApp1 = new SparkAppInfo( "app-789", new SparkAppInfo.State() );
    SparkAppInfo sparkApp2 = new SparkAppInfo( "app-789", new SparkAppInfo.State() );

    RequestInfo info1 = new RequestInfo( "req-123", clientEndpoint1, driverEndpoint1, sparkApp1 );
    RequestInfo info2 = new RequestInfo( "req-123", clientEndpoint2, driverEndpoint2, sparkApp2 );

    assertTrue( info1.equals( info2 ) );
    assertTrue( info2.equals( info1 ) );
  }

  @Test
  public void testEqualsWithDifferentRequestUUID() {
    EndpointInfo clientEndpoint = new EndpointInfo( clientSession, closeReason );
    EndpointInfo driverEndpoint = new EndpointInfo( driverSession, closeReason );

    RequestInfo info1 = new RequestInfo( "req-123", clientEndpoint, driverEndpoint, sparkAppInfo );
    RequestInfo info2 = new RequestInfo( "req-456",
      new EndpointInfo( clientSession, closeReason ),
      new EndpointInfo( driverSession, closeReason ),
      sparkAppInfo
    );

    assertFalse( info1.equals( info2 ) );
  }

  @Test
  public void testEqualsWithDifferentSparkApp() {
    EndpointInfo clientEndpoint = new EndpointInfo( clientSession, closeReason );
    EndpointInfo driverEndpoint = new EndpointInfo( driverSession, closeReason );
    SparkAppInfo sparkApp1 = new SparkAppInfo( "app-789", new SparkAppInfo.State() );
    SparkAppInfo sparkApp2 = new SparkAppInfo( "app-999", new SparkAppInfo.State() );

    RequestInfo info1 = new RequestInfo( "req-123", clientEndpoint, driverEndpoint, sparkApp1 );
    RequestInfo info2 = new RequestInfo( "req-123",
      new EndpointInfo( clientSession, closeReason ),
      new EndpointInfo( driverSession, closeReason ),
      sparkApp2
    );

    assertFalse( info1.equals( info2 ) );
  }

  @Test
  public void testEqualsIgnoreSparkConfig() {
    EndpointInfo clientEndpoint = new EndpointInfo( clientSession, closeReason );
    EndpointInfo driverEndpoint = new EndpointInfo( driverSession, closeReason );

    RequestInfo info1 = new RequestInfo( "req-123", clientEndpoint, driverEndpoint, sparkAppInfo );
    RequestInfo info2 = new RequestInfo( "req-123",
      new EndpointInfo( clientSession, closeReason ),
      new EndpointInfo( driverSession, closeReason ),
      sparkAppInfo
    );

    Map<String, String> config = new HashMap<>();
    config.put( "key", "value" );
    info2.setSparkConfig( config );

    assertTrue( info1.equals( info2 ) );
  }

  @Test
  public void testHashCodeConsistency() {
    EndpointInfo clientEndpoint1 = new EndpointInfo( clientSession, closeReason );
    EndpointInfo driverEndpoint1 = new EndpointInfo( driverSession, closeReason );
    EndpointInfo clientEndpoint2 = new EndpointInfo(
      new SessionInfo( "client-session-123" ),
      new CloseReasonInfo( 1000, "Normal" )
    );
    EndpointInfo driverEndpoint2 = new EndpointInfo(
      new SessionInfo( "driver-session-456" ),
      new CloseReasonInfo( 1000, "Normal" )
    );
    SparkAppInfo sparkApp1 = new SparkAppInfo( "app-789", new SparkAppInfo.State() );
    SparkAppInfo sparkApp2 = new SparkAppInfo( "app-789", new SparkAppInfo.State() );

    RequestInfo info1 = new RequestInfo( "req-123", clientEndpoint1, driverEndpoint1, sparkApp1 );
    RequestInfo info2 = new RequestInfo( "req-123", clientEndpoint2, driverEndpoint2, sparkApp2 );

    assertEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testHashCodeDifferentRequestUUID() {
    EndpointInfo clientEndpoint = new EndpointInfo( clientSession, closeReason );
    EndpointInfo driverEndpoint = new EndpointInfo( driverSession, closeReason );

    RequestInfo info1 = new RequestInfo( "req-123", clientEndpoint, driverEndpoint, sparkAppInfo );
    RequestInfo info2 = new RequestInfo( "req-456",
      new EndpointInfo( clientSession, closeReason ),
      new EndpointInfo( driverSession, closeReason ),
      sparkAppInfo
    );

    assertNotEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testHashCodeAndEqualsContract() {
    EndpointInfo clientEndpoint1 = new EndpointInfo( clientSession, closeReason );
    EndpointInfo driverEndpoint1 = new EndpointInfo( driverSession, closeReason );
    EndpointInfo clientEndpoint2 = new EndpointInfo(
      new SessionInfo( "client-session-123" ),
      new CloseReasonInfo( 1000, "Normal" )
    );
    EndpointInfo driverEndpoint2 = new EndpointInfo(
      new SessionInfo( "driver-session-456" ),
      new CloseReasonInfo( 1000, "Normal" )
    );
    SparkAppInfo sparkApp1 = new SparkAppInfo( "app-789", new SparkAppInfo.State() );
    SparkAppInfo sparkApp2 = new SparkAppInfo( "app-789", new SparkAppInfo.State() );

    RequestInfo info1 = new RequestInfo( "req-123", clientEndpoint1, driverEndpoint1, sparkApp1 );
    RequestInfo info2 = new RequestInfo( "req-123", clientEndpoint2, driverEndpoint2, sparkApp2 );

    assertTrue( info1.equals( info2 ) );
    assertEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testHashCodeAndEqualsWithMultipleInstances() {
    EndpointInfo clientEndpoint1 = new EndpointInfo( clientSession, closeReason );
    EndpointInfo driverEndpoint1 = new EndpointInfo( driverSession, closeReason );
    EndpointInfo clientEndpoint2 = new EndpointInfo(
      new SessionInfo( "client-session-123" ),
      new CloseReasonInfo( 1000, "Normal" )
    );
    EndpointInfo driverEndpoint2 = new EndpointInfo(
      new SessionInfo( "driver-session-456" ),
      new CloseReasonInfo( 1000, "Normal" )
    );
    SparkAppInfo sparkApp1 = new SparkAppInfo( "app-789", new SparkAppInfo.State() );
    SparkAppInfo sparkApp2 = new SparkAppInfo( "app-789", new SparkAppInfo.State() );
    SparkAppInfo sparkApp3 = new SparkAppInfo( "app-999", new SparkAppInfo.State() );

    RequestInfo info1 = new RequestInfo( "req-123", clientEndpoint1, driverEndpoint1, sparkApp1 );
    RequestInfo info2 = new RequestInfo( "req-123", clientEndpoint2, driverEndpoint2, sparkApp2 );
    RequestInfo info3 = new RequestInfo( "req-456",
      new EndpointInfo( clientSession, closeReason ),
      new EndpointInfo( driverSession, closeReason ),
      sparkApp3
    );

    assertEquals( info1, info2 );
    assertEquals( info1.hashCode(), info2.hashCode() );
    assertNotEquals( info1, info3 );
    assertNotEquals( info1.hashCode(), info3.hashCode() );
  }

  // ─── stopReasonInfo tests ───────────────────────────────────────────────────

  @Test
  public void testSetAndGetStopReasonInfo() {
    RequestInfo info = new RequestInfo();
    assertNull( info.getStopReasonInfo() );
    StopReasonInfo sri = new StopReasonInfo( "FAILED", "Error executing transformation", "java.net.UnknownHostException: FAILURE" );
    info.setStopReasonInfo( sri );
    assertEquals( sri, info.getStopReasonInfo() );
    assertEquals( "FAILED", info.getStopReasonInfo().getStatus() );
    assertEquals( "Error executing transformation", info.getStopReasonInfo().getReasonPhrase() );
    assertEquals( "java.net.UnknownHostException: FAILURE", info.getStopReasonInfo().getErrorMessage() );
  }

  @Test
  public void testSetStopReasonInfo_NullValue() {
    RequestInfo info = new RequestInfo();
    info.setStopReasonInfo( new StopReasonInfo( "SUCCESS", "Completed", null ) );
    info.setStopReasonInfo( null );
    assertNull( info.getStopReasonInfo() );
  }

  @Test
  public void testEqualsAndHashCode_IncludesStopReasonInfo() {
    StopReasonInfo sri1 = new StopReasonInfo( "FAILED", "Error executing transformation", "some error" );
    StopReasonInfo sri2 = new StopReasonInfo( "FAILED", "Error executing transformation", "some error" );
    StopReasonInfo sri3 = new StopReasonInfo( "FAILED", "Error executing transformation", "different error" );

    RequestInfo info1 = new RequestInfo();
    info1.setStopReasonInfo( sri1 );

    RequestInfo info2 = new RequestInfo();
    info2.setStopReasonInfo( sri2 );

    RequestInfo info3 = new RequestInfo();
    info3.setStopReasonInfo( sri3 );

    assertEquals( info1, info2 );
    assertEquals( info1.hashCode(), info2.hashCode() );
    assertNotEquals( info1, info3 );
  }

  @Test
  public void testToString_IncludesStopReasonInfo() {
    RequestInfo info = new RequestInfo();
    info.setStopReasonInfo( new StopReasonInfo( "FAILED", "Error executing transformation", "some error" ) );
    String str = info.toString();
    assertTrue( str.contains( "stopReasonInfo" ) );
  }
}

