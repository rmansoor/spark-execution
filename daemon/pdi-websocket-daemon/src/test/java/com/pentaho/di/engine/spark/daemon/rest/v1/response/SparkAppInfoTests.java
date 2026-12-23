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

import org.apache.spark.launcher.SparkAppHandle;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link SparkAppInfo} and its inner classes {@link SparkAppInfo.SparkAppInfoListener}
 * and {@link SparkAppInfo.State}.
 *
 * @author Hoth Team
 */
public class SparkAppInfoTests {

  private static final String APP_ID = "app-12345";
  private static final String NEW_APP_ID = "app-67890";

  @Mock
  private SparkAppHandle mockHandle;

  @Before
  public void setUp() {
    MockitoAnnotations.openMocks( this );
  }

  // =========================================================================
  // SparkAppInfo constructors / getters / setters
  // =========================================================================

  @Test
  public void testDefaultConstructor_hasNullFields() {
    SparkAppInfo info = new SparkAppInfo();
    assertNull( info.getAppId() );
    assertNull( info.getState() );
  }

  @Test
  public void testConstructor_withSparkState_wrapsStateCorrectly() {
    SparkAppInfo info = new SparkAppInfo( APP_ID, SparkAppHandle.State.RUNNING );
    assertEquals( APP_ID, info.getAppId() );
    assertEquals( "RUNNING", info.getState().getName() );
    assertFalse( info.getState().getIsFinal() );
  }

  @Test
  public void testConstructor_withNullSparkState_setsStateNull() {
    SparkAppInfo info = new SparkAppInfo( APP_ID, (SparkAppHandle.State) null );
    assertEquals( APP_ID, info.getAppId() );
    assertNull( info.getState() );
  }

  @Test
  public void testConstructor_withStateObject_setsStateDirectly() {
    SparkAppInfo.State state = new SparkAppInfo.State( SparkAppHandle.State.FINISHED );
    SparkAppInfo info = new SparkAppInfo( APP_ID, state );
    assertEquals( APP_ID, info.getAppId() );
    assertEquals( "FINISHED", info.getState().getName() );
    assertTrue( info.getState().getIsFinal() );
  }

  @Test
  public void testConstructor_fromSparkAppHandle_populatesFields() {
    when( mockHandle.getAppId() ).thenReturn( APP_ID );
    when( mockHandle.getState() ).thenReturn( SparkAppHandle.State.RUNNING );
    SparkAppInfo info = new SparkAppInfo( mockHandle );
    assertEquals( APP_ID, info.getAppId() );
    assertEquals( "RUNNING", info.getState().getName() );
  }

  @Test
  public void testConstructor_fromNullSparkAppHandle_hasNullFields() {
    SparkAppInfo info = new SparkAppInfo( (SparkAppHandle) null );
    assertNull( info.getAppId() );
    assertNull( info.getState() );
  }

  @Test
  public void testConstructor_fromSparkAppHandle_withNullState_setsStateNull() {
    when( mockHandle.getAppId() ).thenReturn( APP_ID );
    when( mockHandle.getState() ).thenReturn( null );
    SparkAppInfo info = new SparkAppInfo( mockHandle );
    assertEquals( APP_ID, info.getAppId() );
    assertNull( info.getState() );
  }

  @Test
  public void testSetState_withSparkState_wrapsCorrectly() {
    SparkAppInfo info = new SparkAppInfo();
    info.setState( SparkAppHandle.State.FAILED );
    assertEquals( "FAILED", info.getState().getName() );
    assertTrue( info.getState().getIsFinal() );
  }

  @Test
  public void testSetState_withNullSparkState_setsStateNull() {
    SparkAppInfo info = new SparkAppInfo( APP_ID, SparkAppHandle.State.RUNNING );
    info.setState( (SparkAppHandle.State) null );
    assertNull( info.getState() );
  }

  // =========================================================================
  // SparkAppInfo equals / hashCode / toString
  // =========================================================================

  @Test
  public void testEquals_sameInstance_returnsTrue() {
    SparkAppInfo info = new SparkAppInfo( APP_ID, SparkAppHandle.State.RUNNING );
    assertTrue( info.equals( info ) );
  }

  @Test
  public void testEquals_equalObjects_returnsTrue() {
    SparkAppInfo a = new SparkAppInfo( APP_ID, SparkAppHandle.State.RUNNING );
    SparkAppInfo b = new SparkAppInfo( APP_ID, SparkAppHandle.State.RUNNING );
    assertEquals( a, b );
  }

  @Test
  public void testEquals_differentAppId_returnsFalse() {
    SparkAppInfo a = new SparkAppInfo( APP_ID, SparkAppHandle.State.RUNNING );
    SparkAppInfo b = new SparkAppInfo( NEW_APP_ID, SparkAppHandle.State.RUNNING );
    assertNotEquals( a, b );
  }

  @Test
  public void testEquals_differentState_returnsFalse() {
    SparkAppInfo a = new SparkAppInfo( APP_ID, SparkAppHandle.State.RUNNING );
    SparkAppInfo b = new SparkAppInfo( APP_ID, SparkAppHandle.State.FINISHED );
    assertNotEquals( a, b );
  }

  @Test
  public void testEquals_nullObject_returnsFalse() {
    SparkAppInfo info = new SparkAppInfo( APP_ID, SparkAppHandle.State.RUNNING );
    assertNotEquals( null, info );
  }

  @Test
  public void testEquals_differentClass_returnsFalse() {
    SparkAppInfo info = new SparkAppInfo( APP_ID, SparkAppHandle.State.RUNNING );
    assertNotEquals( "not-a-spark-app-info", info );
  }

  @Test
  public void testHashCode_equalObjects_haveSameHashCode() {
    SparkAppInfo a = new SparkAppInfo( APP_ID, SparkAppHandle.State.RUNNING );
    SparkAppInfo b = new SparkAppInfo( APP_ID, SparkAppHandle.State.RUNNING );
    assertEquals( a.hashCode(), b.hashCode() );
  }

  @Test
  public void testToString_containsAppIdAndState() {
    SparkAppInfo info = new SparkAppInfo( APP_ID, SparkAppHandle.State.RUNNING );
    String str = info.toString();
    assertTrue( str.contains( APP_ID ) );
    assertTrue( str.contains( "RUNNING" ) );
  }

  // =========================================================================
  // SparkAppInfo.State inner class
  // =========================================================================

  @Test
  public void testState_defaultConstructor_hasNullFields() {
    SparkAppInfo.State state = new SparkAppInfo.State();
    assertNull( state.getName() );
    assertFalse( state.getIsFinal() );
  }

  @Test
  public void testState_constructFromFinished_isFinalTrue() {
    SparkAppInfo.State state = new SparkAppInfo.State( SparkAppHandle.State.FINISHED );
    assertEquals( "FINISHED", state.getName() );
    assertTrue( state.getIsFinal() );
  }

  @Test
  public void testState_constructFromRunning_isFinalFalse() {
    SparkAppInfo.State state = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    assertEquals( "RUNNING", state.getName() );
    assertFalse( state.getIsFinal() );
  }

  @Test
  public void testState_constructFromNullState_hasNullFields() {
    SparkAppInfo.State state = new SparkAppInfo.State( null );
    assertNull( state.getName() );
    assertFalse( state.getIsFinal() );
  }

  @Test
  public void testState_equals_sameInstance_returnsTrue() {
    SparkAppInfo.State state = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    assertTrue( state.equals( state ) );
  }

  @Test
  public void testState_equals_equalObjects_returnsTrue() {
    SparkAppInfo.State a = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    SparkAppInfo.State b = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    assertEquals( a, b );
  }

  @Test
  public void testState_equals_differentName_returnsFalse() {
    SparkAppInfo.State a = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    SparkAppInfo.State b = new SparkAppInfo.State( SparkAppHandle.State.FINISHED );
    assertNotEquals( a, b );
  }

  @Test
  public void testState_equals_nullObject_returnsFalse() {
    SparkAppInfo.State state = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    assertNotEquals( null, state );
  }

  @Test
  public void testState_equals_differentClass_returnsFalse() {
    SparkAppInfo.State state = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    assertNotEquals( "string", state );
  }

  @Test
  public void testState_hashCode_equalObjects_haveSameHashCode() {
    SparkAppInfo.State a = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    SparkAppInfo.State b = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    assertEquals( a.hashCode(), b.hashCode() );
  }

  @Test
  public void testState_toString_containsNameAndIsFinal() {
    SparkAppInfo.State state = new SparkAppInfo.State( SparkAppHandle.State.FINISHED );
    String str = state.toString();
    assertTrue( str.contains( "FINISHED" ) );
    assertTrue( str.contains( "true" ) );
  }

  // =========================================================================
  // SparkAppInfoListener -- non-k8s stateChanged
  // =========================================================================

  @Test
  public void testStateChanged_updatesStateToRunning() {
    SparkAppInfo info = new SparkAppInfo( APP_ID, (SparkAppHandle.State) null );
    SparkAppInfo.SparkAppInfoListener listener = new SparkAppInfo.SparkAppInfoListener( info );
    when( mockHandle.getState() ).thenReturn( SparkAppHandle.State.RUNNING );

    listener.stateChanged( mockHandle );

    assertEquals( "RUNNING", info.getState().getName() );
    assertFalse( info.getState().getIsFinal() );
  }

  @Test
  public void testStateChanged_updatesStateToFinished() {
    SparkAppInfo info = new SparkAppInfo( APP_ID, SparkAppHandle.State.RUNNING );
    SparkAppInfo.SparkAppInfoListener listener = new SparkAppInfo.SparkAppInfoListener( info );
    when( mockHandle.getState() ).thenReturn( SparkAppHandle.State.FINISHED );

    listener.stateChanged( mockHandle );

    assertEquals( "FINISHED", info.getState().getName() );
    assertTrue( info.getState().getIsFinal() );
  }

  @Test
  public void testStateChanged_updatesStateToKilled() {
    SparkAppInfo info = new SparkAppInfo( APP_ID, SparkAppHandle.State.RUNNING );
    SparkAppInfo.SparkAppInfoListener listener = new SparkAppInfo.SparkAppInfoListener( info );
    when( mockHandle.getState() ).thenReturn( SparkAppHandle.State.KILLED );

    listener.stateChanged( mockHandle );

    assertEquals( "KILLED", info.getState().getName() );
    assertTrue( info.getState().getIsFinal() );
  }

  @Test
  public void testStateChanged_updatesStateToSubmitted() {
    SparkAppInfo info = new SparkAppInfo( APP_ID, (SparkAppHandle.State) null );
    SparkAppInfo.SparkAppInfoListener listener = new SparkAppInfo.SparkAppInfoListener( info );
    when( mockHandle.getState() ).thenReturn( SparkAppHandle.State.SUBMITTED );

    listener.stateChanged( mockHandle );

    assertEquals( "SUBMITTED", info.getState().getName() );
    assertFalse( info.getState().getIsFinal() );
  }

  @Test
  public void testStateChanged_nullAppHandle_noException() {
    SparkAppInfo info = new SparkAppInfo( APP_ID, SparkAppHandle.State.RUNNING );
    SparkAppInfo.SparkAppInfoListener listener = new SparkAppInfo.SparkAppInfoListener( info );

    listener.stateChanged( null );

    assertEquals( "RUNNING", info.getState().getName() );
  }

  @Test
  public void testStateChanged_nullSparkAppInfo_noException() {
    SparkAppInfo.SparkAppInfoListener listener = new SparkAppInfo.SparkAppInfoListener( null );
    when( mockHandle.getState() ).thenReturn( SparkAppHandle.State.RUNNING );

    listener.stateChanged( mockHandle );

    // Guard clause exits before consulting the handle -- getState() must never be called
    verify( mockHandle, never() ).getState();
  }


  // =========================================================================
  // SparkAppInfoListener -- non-k8s infoChanged
  // =========================================================================

  @Test
  public void testInfoChanged_updatesAppIdAndState() {
    SparkAppInfo info = new SparkAppInfo();
    SparkAppInfo.SparkAppInfoListener listener = new SparkAppInfo.SparkAppInfoListener( info );
    when( mockHandle.getAppId() ).thenReturn( NEW_APP_ID );
    when( mockHandle.getState() ).thenReturn( SparkAppHandle.State.FINISHED );

    listener.infoChanged( mockHandle );

    assertEquals( NEW_APP_ID, info.getAppId() );
    assertEquals( "FINISHED", info.getState().getName() );
    assertTrue( info.getState().getIsFinal() );
  }

  @Test
  public void testInfoChanged_updatesOnlyAppId_whenStateIsNull() {
    SparkAppInfo info = new SparkAppInfo( APP_ID, SparkAppHandle.State.RUNNING );
    SparkAppInfo.SparkAppInfoListener listener = new SparkAppInfo.SparkAppInfoListener( info );
    when( mockHandle.getAppId() ).thenReturn( NEW_APP_ID );
    when( mockHandle.getState() ).thenReturn( null );

    listener.infoChanged( mockHandle );

    assertEquals( NEW_APP_ID, info.getAppId() );
    assertEquals( "RUNNING", info.getState().getName() );
  }

  @Test
  public void testInfoChanged_updatesOnlyState_whenAppIdIsNull() {
    SparkAppInfo info = new SparkAppInfo( APP_ID, SparkAppHandle.State.RUNNING );
    SparkAppInfo.SparkAppInfoListener listener = new SparkAppInfo.SparkAppInfoListener( info );
    when( mockHandle.getAppId() ).thenReturn( null );
    when( mockHandle.getState() ).thenReturn( SparkAppHandle.State.FAILED );

    listener.infoChanged( mockHandle );

    assertEquals( APP_ID, info.getAppId() );
    assertEquals( "FAILED", info.getState().getName() );
    assertTrue( info.getState().getIsFinal() );
  }

  @Test
  public void testInfoChanged_nullAppHandle_noException() {
    SparkAppInfo info = new SparkAppInfo( APP_ID, SparkAppHandle.State.RUNNING );
    SparkAppInfo.SparkAppInfoListener listener = new SparkAppInfo.SparkAppInfoListener( info );

    listener.infoChanged( null );

    assertEquals( APP_ID, info.getAppId() );
    assertEquals( "RUNNING", info.getState().getName() );
  }

  @Test
  public void testInfoChanged_nullSparkAppInfo_noException() {
    SparkAppInfo.SparkAppInfoListener listener = new SparkAppInfo.SparkAppInfoListener( null );
    when( mockHandle.getAppId() ).thenReturn( NEW_APP_ID );
    when( mockHandle.getState() ).thenReturn( SparkAppHandle.State.RUNNING );

    listener.infoChanged( mockHandle );

    // Guard clause exits before reading handle fields -- appId must never be read
    verify( mockHandle, never() ).getAppId();
  }
}

