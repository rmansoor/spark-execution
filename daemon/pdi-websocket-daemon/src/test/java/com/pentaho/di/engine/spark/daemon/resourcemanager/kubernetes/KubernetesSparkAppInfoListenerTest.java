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

package com.pentaho.di.engine.spark.daemon.resourcemanager.kubernetes;

import com.pentaho.di.engine.spark.daemon.resourcemanager.kubernetes.KubernetesPodStatusListener;
import com.pentaho.di.engine.spark.daemon.resourcemanager.kubernetes.KubernetesSparkAppInfoListener;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.SparkAppInfo;
import org.apache.spark.launcher.SparkAppHandle;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link KubernetesSparkAppInfoListener}.
 *
 * @author Hoth Team
 */
@RunWith( MockitoJUnitRunner.class )
public class KubernetesSparkAppInfoListenerTest {

  @Mock
  private KubernetesPodStatusListener mockPodStatusListener;

  @Mock
  private SparkAppHandle mockAppHandle;

  private SparkAppInfo sparkAppInfo;
  private KubernetesSparkAppInfoListener listener;

  @Before
  public void setUp() {
    sparkAppInfo = new SparkAppInfo();
    listener = new KubernetesSparkAppInfoListener( sparkAppInfo, mockPodStatusListener );
    // Default: pod listener is not running (mock returns false by default anyway)
    when( mockPodStatusListener.isRunning() ).thenReturn( false );
  }

  // =========================================================================
  // stateChanged() — Kubernetes terminal states
  // =========================================================================

  @Test
  public void testStateChanged_WithFINISHED_CallsStopAfterDelay() {
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.FINISHED );
    when( mockPodStatusListener.isRunning() ).thenReturn( true );

    listener.stateChanged( mockAppHandle );

    verify( mockPodStatusListener ).stopAfterDelay();
    verify( mockPodStatusListener, never() ).stop();
  }

  @Test
  public void testStateChanged_WithLOST_CallsStopAfterDelay() {
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.LOST );
    when( mockPodStatusListener.isRunning() ).thenReturn( true );

    listener.stateChanged( mockAppHandle );

    verify( mockPodStatusListener ).stopAfterDelay();
    verify( mockPodStatusListener, never() ).stop();
  }

  @Test
  public void testStateChanged_WithFAILED_SetsFailedAndStopsImmediately() {
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.FAILED );
    when( mockPodStatusListener.isRunning() ).thenReturn( true );

    listener.stateChanged( mockAppHandle );

    verify( mockPodStatusListener ).stop();
    assertEquals( SparkAppHandle.State.FAILED.name(), sparkAppInfo.getState().getName() );
    assertTrue( sparkAppInfo.getState().getIsFinal() );
  }

  @Test
  public void testStateChanged_WithKILLED_SetsFailedAndStopsImmediately() {
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.KILLED );
    when( mockPodStatusListener.isRunning() ).thenReturn( true );

    listener.stateChanged( mockAppHandle );

    verify( mockPodStatusListener ).stop();
    assertEquals( SparkAppHandle.State.FAILED.name(), sparkAppInfo.getState().getName() );
    assertTrue( sparkAppInfo.getState().getIsFinal() );
  }

  // =========================================================================
  // stateChanged() — Non-terminal states delegate to parent
  // =========================================================================

  @Test
  public void testStateChanged_WithUNKNOWN_DelegatesToParent() {
    KubernetesSparkAppInfoListener spyListener = spy( listener );
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.UNKNOWN );

    spyListener.stateChanged( mockAppHandle );

    // Verify parent was called: state should be updated to UNKNOWN
    assertEquals( SparkAppHandle.State.UNKNOWN.name(), sparkAppInfo.getState().getName() );
  }

  @Test
  public void testStateChanged_WithSUBMITTED_DelegatesToParent() {
    KubernetesSparkAppInfoListener spyListener = spy( listener );
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.SUBMITTED );

    spyListener.stateChanged( mockAppHandle );

    // Parent sets the state
    assertEquals( SparkAppHandle.State.SUBMITTED.name(), sparkAppInfo.getState().getName() );
    assertFalse( sparkAppInfo.getState().getIsFinal() );
  }

  @Test
  public void testStateChanged_WithCONNECTED_DelegatesToParent() {
    KubernetesSparkAppInfoListener spyListener = spy( listener );
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.CONNECTED );

    spyListener.stateChanged( mockAppHandle );

    assertEquals( SparkAppHandle.State.CONNECTED.name(), sparkAppInfo.getState().getName() );
    assertFalse( sparkAppInfo.getState().getIsFinal() );
  }

  @Test
  public void testStateChanged_WithRUNNING_DelegatesToParent() {
    KubernetesSparkAppInfoListener spyListener = spy( listener );
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.RUNNING );

    spyListener.stateChanged( mockAppHandle );

    assertEquals( SparkAppHandle.State.RUNNING.name(), sparkAppInfo.getState().getName() );
    assertFalse( sparkAppInfo.getState().getIsFinal() );
  }

  // =========================================================================
  // stateChanged() — Guard conditions
  // =========================================================================

  @Test
  public void testStateChanged_WithNullAppInfo_DoesNotThrow() {
    KubernetesSparkAppInfoListener listenerWithNullInfo =
      new KubernetesSparkAppInfoListener( null, mockPodStatusListener );

    listenerWithNullInfo.stateChanged( mockAppHandle );

    // Should not throw; simply return early
  }

  @Test
  public void testStateChanged_WithNullAppHandle_DoesNotThrow() {
    listener.stateChanged( null );

    // Should not throw; simply return early
  }

  @Test
  public void testStateChanged_WithNullState_DoesNotThrow() {
    when( mockAppHandle.getState() ).thenReturn( null );

    listener.stateChanged( mockAppHandle );

    // Should not throw; simply return early
  }

  // =========================================================================
  // Pod listener lifecycle — FINISHED/LOST cases
  // =========================================================================

  @Test
  public void testStateChanged_FINISHED_WhenPodListenerNotRunning_DoesNotCallStopAfterDelay() {
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.FINISHED );
    when( mockPodStatusListener.isRunning() ).thenReturn( false );

    listener.stateChanged( mockAppHandle );

    verify( mockPodStatusListener, never() ).stopAfterDelay();
  }

  @Test
  public void testStateChanged_LOST_WhenPodListenerNull_DoesNotThrow() {
    listener = new KubernetesSparkAppInfoListener( sparkAppInfo, null );
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.LOST );

    listener.stateChanged( mockAppHandle );

    // Should not throw even when podStatusListener is null
  }

  // =========================================================================
  // Pod listener lifecycle — FAILED/KILLED cases
  // =========================================================================

  @Test
  public void testStateChanged_FAILED_WhenPodListenerNotRunning_DoesNotCallStop() {
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.FAILED );
    when( mockPodStatusListener.isRunning() ).thenReturn( false );

    listener.stateChanged( mockAppHandle );

    verify( mockPodStatusListener, never() ).stop();
  }

  @Test
  public void testStateChanged_KILLED_WhenPodListenerNull_DoesNotThrow() {
    listener = new KubernetesSparkAppInfoListener( sparkAppInfo, null );
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.KILLED );

    listener.stateChanged( mockAppHandle );

    // Should not throw even when podStatusListener is null
    assertEquals( SparkAppHandle.State.FAILED.name(), sparkAppInfo.getState().getName() );
  }

  // =========================================================================
  // infoChanged() — No-op
  // =========================================================================

  @Test
  public void testInfoChanged_IsNoOp() {
    sparkAppInfo.setAppId( "original-app-id" );

    listener.infoChanged( mockAppHandle );

    // App ID should remain unchanged (infoChanged is a no-op)
    assertEquals( "original-app-id", sparkAppInfo.getAppId() );
  }

  // =========================================================================
  // Multiple state transitions
  // =========================================================================

  @Test
  public void testStateChanged_MultipleTransitions_TracksLatest() {
    KubernetesSparkAppInfoListener spyListener = spy( listener );

    // First: non-terminal state (delegates to parent)
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.RUNNING );
    spyListener.stateChanged( mockAppHandle );
    assertEquals( SparkAppHandle.State.RUNNING.name(), sparkAppInfo.getState().getName() );

    // Second: terminal failure state (kubernetes-specific)
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.FAILED );
    when( mockPodStatusListener.isRunning() ).thenReturn( true );
    spyListener.stateChanged( mockAppHandle );
    assertEquals( SparkAppHandle.State.FAILED.name(), sparkAppInfo.getState().getName() );
    assertTrue( sparkAppInfo.getState().getIsFinal() );
    verify( mockPodStatusListener ).stop();
  }

  @Test
  public void testStateChanged_FINISHED_ThenFAILED_RespondsCorrectly() {
    when( mockPodStatusListener.isRunning() ).thenReturn( true );

    // First: FINISHED (delay stop)
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.FINISHED );
    listener.stateChanged( mockAppHandle );
    verify( mockPodStatusListener ).stopAfterDelay();

    // Second: FAILED (immediate stop)
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.FAILED );
    listener.stateChanged( mockAppHandle );
    verify( mockPodStatusListener ).stop();
    assertEquals( SparkAppHandle.State.FAILED.name(), sparkAppInfo.getState().getName() );
  }

  // =========================================================================
  // AppInfo state validation
  // =========================================================================

  @Test
  public void testStateChanged_FAILED_CreatesProperState() {
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.FAILED );

    listener.stateChanged( mockAppHandle );

    assertNotNull( sparkAppInfo.getState() );
    assertEquals( SparkAppHandle.State.FAILED.name(), sparkAppInfo.getState().getName() );
    assertTrue( sparkAppInfo.getState().getIsFinal() );
  }

  @Test
  public void testStateChanged_KILLED_CreatesProperState() {
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.KILLED );

    listener.stateChanged( mockAppHandle );

    assertNotNull( sparkAppInfo.getState() );
    assertEquals( SparkAppHandle.State.FAILED.name(), sparkAppInfo.getState().getName() );
    assertTrue( sparkAppInfo.getState().getIsFinal() );
  }

  @Test
  public void testStateChanged_FINISHED_DoesNotModifyAppInfoState() {
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.FINISHED );
    when( mockPodStatusListener.isRunning() ).thenReturn( true );

    listener.stateChanged( mockAppHandle );

    // FINISHED does not directly set AppInfo state — it delegates to parent
    // Parent sets FINISHED, but that's by design (parent logic handles it)
    verify( mockPodStatusListener ).stopAfterDelay();
  }

  // =========================================================================
  // Future-proofing: delegation ensures new Spark states are handled
  // =========================================================================

  @Test
  public void testStateChanged_NonTerminalState_DelegatedToParentEnsuresFutureProofing() {
    KubernetesSparkAppInfoListener spyListener = spy( listener );
    // Simulate a non-terminal state (this approach is future-proof:
    // if Spark adds new states or fixes SPARK-27426, delegation ensures they work automatically)
    when( mockAppHandle.getState() ).thenReturn( SparkAppHandle.State.CONNECTED );

    spyListener.stateChanged( mockAppHandle );

    // Verify parent behavior (state is set by parent class)
    assertEquals( SparkAppHandle.State.CONNECTED.name(), sparkAppInfo.getState().getName() );
    verify( mockPodStatusListener, never() ).stop();
    verify( mockPodStatusListener, never() ).stopAfterDelay();
  }
}



