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

import com.pentaho.di.engine.spark.daemon.rest.v1.response.SparkAppInfo;
import org.apache.spark.launcher.SparkAppHandle;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.mockito.Mockito.when;

/**
 * Unit tests for SparkAppConverter.
 * Tests the conversion of SparkAppHandle objects to SparkAppInfo POJOs.
 *
 * @author fcamara
 */
public class SparkAppConverterTest {

  private static final String APP_ID = "app-12345";
  private static final String DEFAULT_APP_ID = "default-app-id";
  private static final SparkAppHandle.State RUNNING_STATE = SparkAppHandle.State.RUNNING;
  private static final SparkAppHandle.State FINISHED_STATE = SparkAppHandle.State.FINISHED;
  private static final SparkAppHandle.State UNKNOWN_STATE = SparkAppHandle.State.UNKNOWN;

  private SparkAppConverter sparkAppConverter;

  @Mock
  private SparkAppHandle sparkAppHandle;

  @Before
  public void setUp() {
    MockitoAnnotations.openMocks( this );
    sparkAppConverter = new SparkAppConverter();

    // Setup common mock behaviors
    when( sparkAppHandle.getAppId() ).thenReturn( APP_ID );
    when( sparkAppHandle.getState() ).thenReturn( RUNNING_STATE );
  }

  // ========== Tests for toSparkAppInfo ==========

  /**
   * Test converting null SparkAppHandle returns null
   */
  @Test
  public void testToSparkAppInfo_NullInput() {
    SparkAppInfo result = sparkAppConverter.toSparkAppInfo( null );
    assertNull( "Result should be null for null input", result );
  }

  /**
   * Test converting valid SparkAppHandle returns SparkAppInfo with correct values
   */
  @Test
  public void testToSparkAppInfo_ValidSparkAppHandle() {
    SparkAppInfo result = sparkAppConverter.toSparkAppInfo( sparkAppHandle );

    assertNotNull( "Result should not be null", result );
    assertEquals( "App ID should match", APP_ID, result.getAppId() );
    assertEquals( "State should match", RUNNING_STATE.name(), result.getState().getName() );
  }

  /**
   * Test converting SparkAppHandle with different state
   */
  @Test
  public void testToSparkAppInfo_FinishedState() {
    when( sparkAppHandle.getState() ).thenReturn( FINISHED_STATE );

    SparkAppInfo result = sparkAppConverter.toSparkAppInfo( sparkAppHandle );

    assertNotNull( "Result should not be null", result );
    assertEquals( "State should be FINISHED", FINISHED_STATE.name(), result.getState().getName() );
  }

  // ========== Tests for createSparkAppInfo(SparkAppHandle) ==========

  /**
   * Test createSparkAppInfo with null returns null
   */
  @Test
  public void testCreateSparkAppInfo_NullInput() {
    SparkAppInfo result = sparkAppConverter.createSparkAppInfo( (SparkAppHandle) null );
    assertNull( "Result should be null for null input", result );
  }

  /**
   * Test createSparkAppInfo delegates to toSparkAppInfo
   */
  @Test
  public void testCreateSparkAppInfo_ValidSparkAppHandle() {
    SparkAppInfo result = sparkAppConverter.createSparkAppInfo( sparkAppHandle );

    assertNotNull( "Result should not be null", result );
    assertEquals( "App ID should match", APP_ID, result.getAppId() );
    assertEquals( "State should match", RUNNING_STATE.name(), result.getState().getName() );
  }

  // ========== Tests for createSparkAppInfo(String, State) ==========

  /**
   * Test createSparkAppInfo with explicit parameters
   */
  @Test
  public void testCreateSparkAppInfo_ExplicitParameters() {
    SparkAppInfo result = sparkAppConverter.createSparkAppInfo( APP_ID, RUNNING_STATE );

    assertNotNull( "Result should not be null", result );
    assertEquals( "App ID should match", APP_ID, result.getAppId() );
    assertEquals( "State should match", RUNNING_STATE.name(), result.getState().getName() );
  }

  /**
   * Test createSparkAppInfo with null appId
   */
  @Test
  public void testCreateSparkAppInfo_NullAppId() {
    SparkAppInfo result = sparkAppConverter.createSparkAppInfo( null, RUNNING_STATE );

    assertNotNull( "Result should not be null", result );
    assertNull( "App ID should be null", result.getAppId() );
    assertEquals( "State should match", RUNNING_STATE.name(), result.getState().getName() );
  }

  /**
   * Test createSparkAppInfo with null state
   */
  @Test
  public void testCreateSparkAppInfo_NullState() {
    SparkAppInfo result = sparkAppConverter.createSparkAppInfo( APP_ID, null );

    assertNotNull( "Result should not be null", result );
    assertEquals( "App ID should match", APP_ID, result.getAppId() );
    assertNull( "State should be null", result.getState() );
  }

  // ========== Tests for copySparkAppInfo ==========

  /**
   * Test copySparkAppInfo with null returns null
   */
  @Test
  public void testCopySparkAppInfo_NullInput() {
    SparkAppInfo result = sparkAppConverter.copySparkAppInfo( null );
    assertNull( "Result should be null for null input", result );
  }

  /**
   * Test copySparkAppInfo creates a defensive copy
   */
  @Test
  public void testCopySparkAppInfo_ValidSparkAppInfo() {
    SparkAppInfo original = new SparkAppInfo( APP_ID, RUNNING_STATE );

    SparkAppInfo result = sparkAppConverter.copySparkAppInfo( original );

    assertNotNull( "Result should not be null", result );
    assertEquals( "App ID should match", APP_ID, result.getAppId() );
    assertEquals( "State should match", RUNNING_STATE.name(), result.getState().getName() );
  }

  // ========== Tests for toSparkAppInfoSafe() ==========

  /**
   * Test toSparkAppInfoSafe with null returns null
   */
  @Test
  public void testToSparkAppInfoSafe_NullInput() {
    SparkAppInfo result = sparkAppConverter.toSparkAppInfoSafe( null );
    assertNull( "Result should be null for null input", result );
  }

  /**
   * Test toSparkAppInfoSafe with valid SparkAppHandle
   */
  @Test
  public void testToSparkAppInfoSafe_ValidSparkAppHandle() {
    SparkAppInfo result = sparkAppConverter.toSparkAppInfoSafe( sparkAppHandle );

    assertNotNull( "Result should not be null", result );
    assertEquals( "App ID should match", APP_ID, result.getAppId() );
    assertEquals( "State should match", RUNNING_STATE.name(), result.getState().getName() );
  }

  // ========== Tests for toSparkAppInfoSafe with default ==========

  /**
   * Test toSparkAppInfoSafe with null returns default SparkAppInfo
   */
  @Test
  public void testToSparkAppInfoSafe_NullWithDefault() {
    SparkAppInfo result = sparkAppConverter.toSparkAppInfoSafe( null, DEFAULT_APP_ID );

    assertNotNull( "Result should not be null", result );
    assertEquals( "App ID should be default", DEFAULT_APP_ID, result.getAppId() );
    assertEquals( "State should be UNKNOWN", UNKNOWN_STATE.name(), result.getState().getName() );
  }

  /**
   * Test toSparkAppInfoSafe with valid SparkAppHandle ignores default
   */
  @Test
  public void testToSparkAppInfoSafe_ValidWithDefault() {
    SparkAppInfo result = sparkAppConverter.toSparkAppInfoSafe( sparkAppHandle, DEFAULT_APP_ID );

    assertNotNull( "Result should not be null", result );
    assertEquals( "App ID should match handle", APP_ID, result.getAppId() );
    assertEquals( "State should match", RUNNING_STATE.name(), result.getState().getName() );
  }

  // ========== Edge case tests ==========

  /**
   * Test toSparkAppInfo with SparkAppHandle returning null appId
   */
  @Test
  public void testToSparkAppInfo_NullAppId() {
    when( sparkAppHandle.getAppId() ).thenReturn( null );

    SparkAppInfo result = sparkAppConverter.toSparkAppInfo( sparkAppHandle );

    assertNotNull( "Result should not be null", result );
    assertNull( "App ID should be null", result.getAppId() );
  }

  /**
   * Test toSparkAppInfo with SparkAppHandle returning null state
   */
  @Test
  public void testToSparkAppInfo_NullState() {
    when( sparkAppHandle.getState() ).thenReturn( null );

    SparkAppInfo result = sparkAppConverter.toSparkAppInfo( sparkAppHandle );

    assertNotNull( "Result should not be null", result );
    assertNull( "State should be null", result.getState() );
  }

  /**
   * Test toSparkAppInfo with empty appId
   */
  @Test
  public void testToSparkAppInfo_EmptyAppId() {
    when( sparkAppHandle.getAppId() ).thenReturn( "" );

    SparkAppInfo result = sparkAppConverter.toSparkAppInfo( sparkAppHandle );

    assertNotNull( "Result should not be null", result );
    assertEquals( "App ID should be empty", "", result.getAppId() );
  }

  /**
   * Test all SparkAppHandle states
   */
  @Test
  public void testToSparkAppInfo_AllStates() {
    for ( SparkAppHandle.State state : SparkAppHandle.State.values() ) {
      when( sparkAppHandle.getState() ).thenReturn( state );

      SparkAppInfo result = sparkAppConverter.toSparkAppInfo( sparkAppHandle );

      assertNotNull( "Result should not be null for state: " + state, result );
      assertEquals( "State should match for: " + state, state.name(), result.getState().getName() );
    }
  }
}
