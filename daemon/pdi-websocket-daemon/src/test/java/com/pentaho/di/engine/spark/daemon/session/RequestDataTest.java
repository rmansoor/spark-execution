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

import com.pentaho.di.engine.spark.daemon.spark.SparkConfigGenerator;
import jakarta.websocket.CloseReason;
import jakarta.websocket.Session;
import org.apache.spark.launcher.SparkAppHandle;
import org.junit.Test;
import org.pentaho.di.engine.api.remote.ExecutionRequest;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * Test Case for RequestData and RequestData.Builder classes.
 */
public class RequestDataTest {

  // ========== Tests for RequestData class ==========

  @Test
  public void testSetDriverSession() {
    Session driverSession = mock( Session.class );
    RequestData requestData = new RequestData.Builder().build();

    requestData.setDriverSession( driverSession );

    assertSame( driverSession, requestData.getDriverSession() );
  }

  @Test
  public void testSetConfDir() {
    Path confDir = Paths.get( "/test/conf" );
    RequestData requestData = new RequestData.Builder().build();

    requestData.setConfDir( confDir );

    assertSame( confDir, requestData.getConfDir() );
  }

  @Test
  public void testSetProperties() {
    Map<String, Object> properties = new HashMap<>();
    properties.put( "key1", "value1" );
    properties.put( "key2", 42 );

    RequestData requestData = new RequestData.Builder().build();
    requestData.setProperties( properties );

    assertSame( properties, requestData.getProperties() );
    assertEquals( 2, requestData.getProperties().size() );
    assertEquals( "value1", requestData.getProperties().get( "key1" ) );
    assertEquals( 42, requestData.getProperties().get( "key2" ) );
  }

  @Test
  public void testGetAndSetSparkAppHandle() {
    SparkAppHandle sparkAppHandle = mock( SparkAppHandle.class );
    RequestData requestData = new RequestData.Builder().build();

    assertNull( requestData.getSparkAppHandle() );

    requestData.setSparkAppHandle( sparkAppHandle );

    assertSame( sparkAppHandle, requestData.getSparkAppHandle() );
  }

  @Test
  public void testGetAndSetClientCloseReason() {
    CloseReason closeReason = mock( CloseReason.class );
    RequestData requestData = new RequestData.Builder().build();

    assertNull( requestData.getClientCloseReason() );

    requestData.setClientCloseReason( closeReason );

    assertSame( closeReason, requestData.getClientCloseReason() );
  }

  @Test
  public void testSparkAppHandleStoredInProperties() {
    SparkAppHandle sparkAppHandle = mock( SparkAppHandle.class );
    RequestData requestData = new RequestData.Builder().build();

    requestData.setSparkAppHandle( sparkAppHandle );

    // Verify it's stored in the properties map
    assertTrue( requestData.getProperties().containsKey( "sparkAppHandle" ) );
    assertSame( sparkAppHandle, requestData.getProperties().get( "sparkAppHandle" ) );
  }

  @Test
  public void testClientCloseReasonStoredInProperties() {
    CloseReason closeReason = mock( CloseReason.class );
    RequestData requestData = new RequestData.Builder().build();

    requestData.setClientCloseReason( closeReason );

    // Verify it's stored in the properties map
    assertTrue( requestData.getProperties().containsKey( "clientCloseReason" ) );
    assertSame( closeReason, requestData.getProperties().get( "clientCloseReason" ) );
  }

  @Test
  public void testGetConfigSetterMapNotNull() {
    RequestData requestData = new RequestData.Builder().build();

    assertNotNull( requestData.getConfigSetterMap() );
  }

  @Test
  public void testGetSparkConfigNotNull() {
    RequestData requestData = new RequestData.Builder().build();

    assertNotNull( requestData.getSparkConfig() );
  }

  @Test
  public void testRequestDataSerializable() {
    // Verify that RequestData implements Serializable
    RequestData requestData = new RequestData.Builder().build();
    assertTrue( requestData instanceof java.io.Serializable );
  }

  @Test
  public void testMultipleSettersOnSameInstance() {
    RequestData requestData = new RequestData.Builder()
        .withRequestID( "req-001" )
        .withUserID( "user-001" )
        .build();

    // Test updating driver session multiple times
    Session session1 = mock( Session.class );
    Session session2 = mock( Session.class );

    requestData.setDriverSession( session1 );
    assertSame( session1, requestData.getDriverSession() );

    requestData.setDriverSession( session2 );
    assertSame( session2, requestData.getDriverSession() );
  }

  @Test
  public void testPropertiesMapModification() {
    RequestData requestData = new RequestData.Builder().build();

    Map<String, Object> properties = requestData.getProperties();
    properties.put( "customKey", "customValue" );

    assertEquals( "customValue", requestData.getProperties().get( "customKey" ) );
  }

  @Test
  public void testSparkConfigMapModification() {
    RequestData requestData = new RequestData.Builder().build();

    Map<String, String> sparkConfig = requestData.getSparkConfig();
    sparkConfig.put( "spark.custom.property", "value" );

    assertEquals( "value", requestData.getSparkConfig().get( "spark.custom.property" ) );
  }

  // ========== Tests for RequestData.Builder class ==========

  @Test
  public void testBuilderWithRequestID() {
    String requestID = "test-request-123";
    RequestData requestData = new RequestData.Builder()
        .withRequestID( requestID )
        .build();

    assertEquals( requestID, requestData.getRequestID() );
  }

  @Test
  public void testBuilderWithUserID() {
    String userID = "test-user-456";
    RequestData requestData = new RequestData.Builder()
        .withUserID( userID )
        .build();

    assertEquals( userID, requestData.getUserID() );
  }

  @Test
  public void testBuilderWithClientSession() {
    Session clientSession = mock( Session.class );
    RequestData requestData = new RequestData.Builder()
        .withClientSession( clientSession )
        .build();

    assertSame( clientSession, requestData.getClientSession() );
  }

  @Test
  public void testBuilderWithDriverSession() {
    Session driverSession = mock( Session.class );
    RequestData requestData = new RequestData.Builder()
        .withDriverSession( driverSession )
        .build();

    assertSame( driverSession, requestData.getDriverSession() );
  }

  @Test
  public void testBuilderWithExecutionRequest() {
    ExecutionRequest executionRequest = mock( ExecutionRequest.class );
    RequestData requestData = new RequestData.Builder()
        .withExecutionRequest( executionRequest )
        .build();

    assertSame( executionRequest, requestData.getExecutionRequest() );
  }

  @Test
  public void testBuilderWithReuseSparkContext() {
    RequestData requestData = new RequestData.Builder()
        .withReuseSparkContext( true )
        .build();

    assertTrue( requestData.isReuseSparkContext() );

    RequestData requestData2 = new RequestData.Builder()
        .withReuseSparkContext( false )
        .build();

    assertFalse( requestData2.isReuseSparkContext() );
  }

  @Test
  public void testBuilderWithConfDir() {
    Path confDir = Paths.get( "/tmp/conf" );
    RequestData requestData = new RequestData.Builder()
        .withConfDir( confDir )
        .build();

    assertSame( confDir, requestData.getConfDir() );
  }

  @Test
  public void testBuilderWithConfigSetterMap() {
    Map<String, SparkConfigGenerator.ConfigSetter> configSetterMap = new ConcurrentHashMap<>();
    configSetterMap.put( "key1", mock( SparkConfigGenerator.ConfigSetter.class ) );

    RequestData requestData = new RequestData.Builder()
        .withConfigSetterMap( configSetterMap )
        .build();

    assertSame( configSetterMap, requestData.getConfigSetterMap() );
    assertEquals( 1, requestData.getConfigSetterMap().size() );
  }

  @Test
  public void testBuilderWithDriverCores() {
    int driverCores = 4;
    RequestData requestData = new RequestData.Builder()
        .withDriverCores( driverCores )
        .build();

    assertEquals( driverCores, requestData.getCores() );
  }

  @Test
  public void testBuilderWithDefaultDriverCores() {
    RequestData requestData = new RequestData.Builder()
        .build();

    assertEquals( 1, requestData.getCores() );
  }

  @Test
  public void testBuilderWithDriverMemory() {
    String driverMemory = "2g";
    RequestData requestData = new RequestData.Builder()
        .withDriverMemory( driverMemory )
        .build();

    assertEquals( driverMemory, requestData.getDriverMemory() );
  }

  @Test
  public void testBuilderWithExecutorMemory() {
    String executorMemory = "4g";
    RequestData requestData = new RequestData.Builder()
        .withExecutorMemory( executorMemory )
        .build();

    assertEquals( executorMemory, requestData.getExecutorMemory() );
  }

  @Test
  public void testBuilderWithProperties() {
    Map<String, Object> properties = new HashMap<>();
    properties.put( "prop1", "value1" );
    properties.put( "prop2", 123 );

    RequestData requestData = new RequestData.Builder()
        .withProperties( properties )
        .build();

    assertSame( properties, requestData.getProperties() );
    assertEquals( 2, requestData.getProperties().size() );
  }

  @Test
  public void testBuilderWithSparkConfig() {
    Map<String, String> sparkConfig = new HashMap<>();
    sparkConfig.put( "spark.master", "local[*]" );
    sparkConfig.put( "spark.app.name", "test-app" );

    RequestData requestData = new RequestData.Builder()
        .withSparkConfig( sparkConfig )
        .build();

    assertSame( sparkConfig, requestData.getSparkConfig() );
    assertEquals( 2, requestData.getSparkConfig().size() );
  }

  @Test
  public void testBuilderWithAllProperties() {
    String requestID = "req-001";
    String userID = "user-001";
    Session clientSession = mock( Session.class );
    Session driverSession = mock( Session.class );
    ExecutionRequest executionRequest = mock( ExecutionRequest.class );
    boolean reuseSparkContext = true;
    Path confDir = Paths.get( "/etc/spark/conf" );
    Map<String, SparkConfigGenerator.ConfigSetter> configSetterMap = new ConcurrentHashMap<>();
    int driverCores = 8;
    String driverMemory = "8g";
    String executorMemory = "16g";
    Map<String, Object> properties = new HashMap<>();
    Map<String, String> sparkConfig = new HashMap<>();

    RequestData requestData = new RequestData.Builder()
        .withRequestID( requestID )
        .withUserID( userID )
        .withClientSession( clientSession )
        .withDriverSession( driverSession )
        .withExecutionRequest( executionRequest )
        .withReuseSparkContext( reuseSparkContext )
        .withConfDir( confDir )
        .withConfigSetterMap( configSetterMap )
        .withDriverCores( driverCores )
        .withDriverMemory( driverMemory )
        .withExecutorMemory( executorMemory )
        .withProperties( properties )
        .withSparkConfig( sparkConfig )
        .build();

    assertEquals( requestID, requestData.getRequestID() );
    assertEquals( userID, requestData.getUserID() );
    assertSame( clientSession, requestData.getClientSession() );
    assertSame( driverSession, requestData.getDriverSession() );
    assertSame( executionRequest, requestData.getExecutionRequest() );
    assertTrue( requestData.isReuseSparkContext() );
    assertSame( confDir, requestData.getConfDir() );
    assertSame( configSetterMap, requestData.getConfigSetterMap() );
    assertEquals( driverCores, requestData.getCores() );
    assertEquals( driverMemory, requestData.getDriverMemory() );
    assertEquals( executorMemory, requestData.getExecutorMemory() );
    assertSame( properties, requestData.getProperties() );
    assertSame( sparkConfig, requestData.getSparkConfig() );
  }

  @Test
  public void testBuilderWithNullValues() {
    RequestData requestData = new RequestData.Builder()
        .withRequestID( null )
        .withUserID( null )
        .withClientSession( null )
        .withDriverSession( null )
        .withExecutionRequest( null )
        .withConfDir( null )
        .withDriverMemory( null )
        .withExecutorMemory( null )
        .build();

    assertNull( requestData.getRequestID() );
    assertNull( requestData.getUserID() );
    assertNull( requestData.getClientSession() );
    assertNull( requestData.getDriverSession() );
    assertNull( requestData.getExecutionRequest() );
    assertNull( requestData.getConfDir() );
    assertNull( requestData.getDriverMemory() );
    assertNull( requestData.getExecutorMemory() );
  }

  @Test
  public void testBuilderDefaultValues() {
    RequestData requestData = new RequestData.Builder()
        .build();

    assertNull( requestData.getRequestID() );
    assertNull( requestData.getUserID() );
    assertNull( requestData.getClientSession() );
    assertNull( requestData.getDriverSession() );
    assertNull( requestData.getExecutionRequest() );
    assertFalse( requestData.isReuseSparkContext() );
    assertNull( requestData.getConfDir() );
    assertNotNull( requestData.getConfigSetterMap() );
    assertEquals( 0, requestData.getConfigSetterMap().size() );
    assertEquals( 1, requestData.getCores() );
    assertNull( requestData.getDriverMemory() );
    assertNull( requestData.getExecutorMemory() );
    assertNotNull( requestData.getProperties() );
    assertEquals( 0, requestData.getProperties().size() );
    assertNotNull( requestData.getSparkConfig() );
    assertEquals( 0, requestData.getSparkConfig().size() );
  }

  @Test
  public void testBuilderFluentInterface() {
    // Test that the builder returns itself for method chaining
    RequestData.Builder builder = new RequestData.Builder();

    RequestData.Builder result = builder
        .withRequestID( "test" )
        .withUserID( "user" )
        .withDriverCores( 2 );

    assertNotNull( result );
    assertSame( builder, result );
  }

  @Test
  public void testSparkAppHandlePropertyThroughBuilder() {
    SparkAppHandle sparkAppHandle = mock( SparkAppHandle.class );
    Map<String, Object> properties = new HashMap<>();

    RequestData requestData = new RequestData.Builder()
        .withProperties( properties )
        .build();

    // Set SparkAppHandle after building
    requestData.setSparkAppHandle( sparkAppHandle );

    assertSame( sparkAppHandle, requestData.getSparkAppHandle() );
  }

  @Test
  public void testClientCloseReasonPropertyThroughBuilder() {
    CloseReason closeReason = mock( CloseReason.class );
    Map<String, Object> properties = new HashMap<>();

    RequestData requestData = new RequestData.Builder()
        .withProperties( properties )
        .build();

    // Set CloseReason after building
    requestData.setClientCloseReason( closeReason );

    assertSame( closeReason, requestData.getClientCloseReason() );
  }

  @Test
  public void testBuilderCreatesNewInstance() {
    RequestData.Builder builder = new RequestData.Builder()
        .withRequestID( "req-001" )
        .withUserID( "user-001" );

    RequestData requestData1 = builder.build();
    RequestData requestData2 = builder.build();

    // Should create new instances each time
    assertNotNull( requestData1 );
    assertNotNull( requestData2 );
    // Note: Both will have same values but could be different instances depending on implementation
    assertEquals( requestData1.getRequestID(), requestData2.getRequestID() );
    assertEquals( requestData1.getUserID(), requestData2.getUserID() );
  }

  // =========================================================================
  // cancelRequested flag — cancel race condition (Window A)
  // =========================================================================

  @Test
  public void testIsCancelRequested_returnsFalse_initially() {
    RequestData requestData = new RequestData.Builder().build();
    assertFalse( requestData.isCancelRequested() );
  }

  @Test
  public void testMarkCancelRequested_setsFlag() {
    RequestData requestData = new RequestData.Builder().build();
    assertTrue( requestData.markCancelRequested() );
    assertTrue( requestData.isCancelRequested() );
  }

  @Test
  public void testMarkCancelRequested_isIdempotent() {
    RequestData requestData = new RequestData.Builder().build();
    assertTrue( requestData.markCancelRequested() );
    assertFalse( requestData.markCancelRequested() );
    assertTrue( requestData.isCancelRequested() );
  }

  // ─── stopReason / stopStatus / errorMessage tests ───────────────────────────

  @Test
  public void testSetAndGetStopReason() {
    RequestData requestData = new RequestData.Builder().build();
    assertNull( requestData.getStopReason() );
    requestData.setStopReason( "Error executing transformation" );
    assertEquals( "Error executing transformation", requestData.getStopReason() );
  }

  @Test
  public void testSetAndGetStopStatus() {
    RequestData requestData = new RequestData.Builder().build();
    assertNull( requestData.getStopStatus() );
    requestData.setStopStatus( "FAILED" );
    assertEquals( "FAILED", requestData.getStopStatus() );
  }

  @Test
  public void testSetAndGetErrorMessage() {
    RequestData requestData = new RequestData.Builder().build();
    assertNull( requestData.getErrorMessage() );
    requestData.setErrorMessage( "java.net.UnknownHostException: FAILURE" );
    assertEquals( "java.net.UnknownHostException: FAILURE", requestData.getErrorMessage() );
  }

  @Test
  public void testSetErrorMessage_OverwritesExistingValue() {
    RequestData requestData = new RequestData.Builder().build();
    requestData.setErrorMessage( "first error" );
    requestData.setErrorMessage( "second error" );
    assertEquals( "second error", requestData.getErrorMessage() );
  }

  @Test
  public void testSetStopReason_UpdatesExistingValue() {
    RequestData requestData = new RequestData.Builder().build();
    requestData.setStopReason( "initial reason" );
    requestData.setStopReason( "updated reason" );
    assertEquals( "updated reason", requestData.getStopReason() );
  }
}

