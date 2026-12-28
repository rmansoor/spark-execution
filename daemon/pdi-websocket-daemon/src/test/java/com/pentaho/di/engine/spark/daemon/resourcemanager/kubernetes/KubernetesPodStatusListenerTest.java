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

import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import com.pentaho.di.engine.spark.daemon.resourcemanager.kubernetes.KubernetesPodStatusListener;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.SparkAppInfo;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodList;
import io.fabric8.kubernetes.api.model.PodStatus;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.FilterWatchListDeletable;
import io.fabric8.kubernetes.client.dsl.MixedOperation;
import io.fabric8.kubernetes.client.dsl.NonNamespaceOperation;
import io.fabric8.kubernetes.client.dsl.PodResource;
import io.fabric8.kubernetes.client.informers.ResourceEventHandler;
import io.fabric8.kubernetes.client.informers.SharedIndexInformer;
import org.apache.spark.launcher.SparkAppHandle;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link KubernetesPodStatusListener}.
 *
 * @author Hoth Team
 */
public class KubernetesPodStatusListenerTest {

  private static final String REQUEST_ID = "test-request-id-123";
  private static final String SPARK_APP_SELECTOR = "spark-app-selector-f23b328c02c84313b6108dde8a968f82";

  @Mock
  private ApplicationProperties config;

  @Mock
  private KubernetesSparkUtils kubernetesSparkUtils;

  @Mock
  private KubernetesClient mockClient;

  @Mock
  private MixedOperation<Pod, PodList, PodResource> mockPods;

  @Mock
  private NonNamespaceOperation<Pod, PodList, PodResource> mockNamespacedPods;

  @Mock
  private PodResource mockPodResource;

  @Mock
  @SuppressWarnings( "rawtypes" )
  private FilterWatchListDeletable mockFiltered;

  @Mock
  private SharedIndexInformer<Pod> mockInformer;

  @Captor
  @SuppressWarnings( "unchecked" )
  private ArgumentCaptor<ResourceEventHandler<Pod>> handlerCaptor;

  private SparkAppInfo sparkAppInfo;

  @SuppressWarnings( "unchecked" )
  @Before
  public void setUp() {
    MockitoAnnotations.openMocks( this );
    sparkAppInfo = new SparkAppInfo();

    when( config.userDefinedSparkProperties() ).thenReturn( new HashMap<>() );
    // A real post-finish window: the mock's default of 0 s made stopAfterDelay() mark the run FINISHED at once, which
    // raced with the phase updates these tests send (flaky: expected FAILED but was FINISHED).
    org.mockito.Mockito.lenient().when( config.getRequestStatusKubernetesFinishWindow() ).thenReturn( 60L );

    // Set up the Fabric8 client mock chain
    when( mockClient.pods() ).thenReturn( mockPods );
    when( mockPods.inNamespace( anyString() ) ).thenReturn( mockNamespacedPods );
    when( mockNamespacedPods.withLabel( anyString(), anyString() ) ).thenReturn( mockFiltered );
    when( mockFiltered.withLabel( anyString(), anyString() ) ).thenReturn( mockFiltered );
    when( mockNamespacedPods.resource( any( Pod.class ) ) ).thenReturn( mockPodResource );
    when( mockFiltered.inform( any() ) ).thenReturn( mockInformer );
  }

  // =========================================================================
  // Helpers
  // =========================================================================

  /**
   * Creates a listener with the mock Kubernetes client pre-injected so that
   * start() does not attempt to create a real client.
   */
  private KubernetesPodStatusListener createListener( String requestId, SparkAppInfo sparkAppInfo,
                                                      boolean clusterMode ) {
    return createListener( requestId, sparkAppInfo, clusterMode, Collections.emptySet() );
  }

  private KubernetesPodStatusListener createListener( String requestId, SparkAppInfo sparkAppInfo,
                                                      boolean clusterMode, Set<String> pendingCancels ) {
    KubernetesPodStatusListener listener =
      new KubernetesPodStatusListener( requestId, sparkAppInfo, config, clusterMode, pendingCancels, kubernetesSparkUtils );
    listener.setKubernetesClient( mockClient );
    return listener;
  }

  /**
   * Starts {@code listener} and returns the {@link ResourceEventHandler} that was registered
   * with the Informer, allowing tests to drive {@code onAdd}, {@code onUpdate}, and
   * {@code onDelete} callbacks directly.
   */
  @SuppressWarnings( "unchecked" )
  private ResourceEventHandler<Pod> startAndCaptureHandler( KubernetesPodStatusListener listener ) {
    listener.start();
    verify( mockFiltered ).inform( handlerCaptor.capture() );
    return handlerCaptor.getValue();
  }

  // =========================================================================
  // start() — guard conditions
  // =========================================================================

  @Test
  public void testStart_doesNotStart_whenRequestIdIsNull() {
    KubernetesPodStatusListener listener =
      new KubernetesPodStatusListener( null, sparkAppInfo, config, false, Collections.emptySet(), kubernetesSparkUtils );
    listener.start();
    assertFalse( listener.isRunning() );
  }

  @Test
  public void testStart_doesNotStart_whenSparkAppInfoIsNull() {
    KubernetesPodStatusListener listener =
      new KubernetesPodStatusListener( REQUEST_ID, null, config, false, Collections.emptySet(), kubernetesSparkUtils );
    listener.start();
    assertFalse( listener.isRunning() );
  }

  @Test
  public void testStart_doesNotStart_whenConfigIsNull() {
    KubernetesPodStatusListener listener =
      new KubernetesPodStatusListener( REQUEST_ID, sparkAppInfo, null, false, Collections.emptySet(), kubernetesSparkUtils );
    listener.start();
    assertFalse( listener.isRunning() );
  }

  @SuppressWarnings( "unchecked" )
  @Test
  public void testStart_opensInformer() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    listener.start();

    assertTrue( listener.isRunning() );
    verify( mockPods ).inNamespace( anyString() );
    verify( mockNamespacedPods ).withLabel( KubernetesPodStatusListener.LABEL_REQUEST_ID, REQUEST_ID );
    verify( mockFiltered ).inform( any() );

    listener.stop();
  }

  // =========================================================================
  // stop() — idempotency
  // =========================================================================

  @Test
  public void testStop_isIdempotent_whenCalledBeforeStart() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    listener.stop();
    listener.stop();
    assertFalse( listener.isRunning() );
  }

  @Test
  public void testStop_stopsInformer() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    listener.start();
    assertTrue( listener.isRunning() );

    listener.stop();

    assertFalse( listener.isRunning() );
    verify( mockInformer ).stop();
  }

  // =========================================================================
  // isRunning()
  // =========================================================================

  @Test
  public void testIsRunning_returnsFalse_beforeStart() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    assertFalse( listener.isRunning() );
  }

  // =========================================================================
  // stopAfterDelay() — sets jobFinished flag
  // =========================================================================

  @Test
  public void testStopAfterDelay_doesNotStopImmediately() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    listener.stopAfterDelay();
    assertFalse( "Listener should not be stopped immediately after stopAfterDelay()",
      listener.isRunning() );
  }

  // =========================================================================
  // ResourceEventHandler — onAdd events
  // =========================================================================

  @Test
  public void testHandler_onAdd_setsAppIdAndPhase() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );

    handler.onAdd( createPod( "Running", SPARK_APP_SELECTOR ) );

    assertEquals( SPARK_APP_SELECTOR, sparkAppInfo.getAppId() );
    assertNotNull( sparkAppInfo.getState() );
    assertEquals( SparkAppHandle.State.RUNNING.name(), sparkAppInfo.getState().getName() );
    assertFalse( sparkAppInfo.getState().getIsFinal() );

    listener.stop();
  }

  @Test
  public void testHandler_onAdd_doesNotOverwriteExistingAppId() {
    sparkAppInfo.setAppId( "already-set-app-selector" );
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );

    handler.onAdd( createPod( "Running", SPARK_APP_SELECTOR ) );

    assertEquals( "already-set-app-selector", sparkAppInfo.getAppId() );

    listener.stop();
  }

  @Test
  public void testHandler_onAdd_noPhase_doesNotSetState() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );

    handler.onAdd( createPodNoPhase( SPARK_APP_SELECTOR ) );

    assertNull( "State must remain null when no phase is present", sparkAppInfo.getState() );
    assertEquals( SPARK_APP_SELECTOR, sparkAppInfo.getAppId() );

    listener.stop();
  }

  @Test
  public void testHandler_onAdd_noAppSelector_doesNotSetAppId() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );

    handler.onAdd( createPodNoLabels( "Running" ) );

    assertNull( "AppId must remain null when no spark-app-selector is present", sparkAppInfo.getAppId() );
    assertEquals( SparkAppHandle.State.RUNNING.name(), sparkAppInfo.getState().getName() );

    listener.stop();
  }

  // =========================================================================
  // ResourceEventHandler — onUpdate events
  // =========================================================================

  @Test
  public void testHandler_onUpdate_updatesPhase() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );

    handler.onAdd( createPod( "Running", SPARK_APP_SELECTOR ) );
    handler.onUpdate( createPod( "Running", SPARK_APP_SELECTOR ), createPod( "Succeeded", SPARK_APP_SELECTOR ) );

    assertEquals( SparkAppHandle.State.FINISHED.name(), sparkAppInfo.getState().getName() );
    assertTrue( "Succeeded must be final", sparkAppInfo.getState().getIsFinal() );
  }

  @Test
  public void testHandler_onUpdate_setsFinalTrue_forSucceededPhase() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );

    handler.onUpdate( null, createPod( "Succeeded", SPARK_APP_SELECTOR ) );

    assertEquals( SparkAppHandle.State.FINISHED.name(), sparkAppInfo.getState().getName() );
    assertTrue( sparkAppInfo.getState().getIsFinal() );
  }

  @Test
  public void testHandler_onUpdate_setsFinalTrue_forFailedPhase() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );

    handler.onUpdate( null, createPod( "Failed", SPARK_APP_SELECTOR ) );

    assertEquals( SparkAppHandle.State.FAILED.name(), sparkAppInfo.getState().getName() );
    assertTrue( sparkAppInfo.getState().getIsFinal() );
  }

  @Test
  public void testHandler_onUpdate_setsFinalFalse_forRunningPhase() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );

    handler.onAdd( createPod( "Running", SPARK_APP_SELECTOR ) );

    assertEquals( SparkAppHandle.State.RUNNING.name(), sparkAppInfo.getState().getName() );
    assertFalse( sparkAppInfo.getState().getIsFinal() );

    listener.stop();
  }

  @Test
  public void testHandler_onUpdate_stopsListener_whenTerminalPhaseInPostFinishWindow() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );
    listener.stopAfterDelay();

    handler.onUpdate( null, createPod( "Succeeded", SPARK_APP_SELECTOR ) );

    assertEquals( SparkAppHandle.State.FINISHED.name(), sparkAppInfo.getState().getName() );
    assertFalse( "Listener must stop after terminal phase in post-finish window", listener.isRunning() );
  }

  @Test
  public void testHandler_onUpdate_stopsListener_whenFailedPhaseInPostFinishWindow() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );
    listener.stopAfterDelay();

    handler.onUpdate( null, createPod( "Failed", SPARK_APP_SELECTOR ) );

    assertEquals( SparkAppHandle.State.FAILED.name(), sparkAppInfo.getState().getName() );
    assertFalse( listener.isRunning() );
  }

  @Test
  public void testHandler_onUpdate_doesNotStop_whenTerminalPhaseOutsidePostFinishWindow() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );

    handler.onUpdate( null, createPod( "Succeeded", SPARK_APP_SELECTOR ) );

    assertEquals( SparkAppHandle.State.FINISHED.name(), sparkAppInfo.getState().getName() );
    assertTrue( "Listener must remain running outside post-finish window", listener.isRunning() );

    listener.stop();
  }

  // =========================================================================
  // ResourceEventHandler — onDelete events
  // =========================================================================

  @Test
  public void testHandler_onDelete_setsSucceeded_whenInPostFinishWindowAndNoTerminalPhase() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );
    listener.stopAfterDelay();

    handler.onDelete( createPod( "Running", SPARK_APP_SELECTOR ), false );

    assertEquals( SparkAppHandle.State.FINISHED.name(), sparkAppInfo.getState().getName() );
    assertTrue( sparkAppInfo.getState().getIsFinal() );
    assertFalse( listener.isRunning() );
  }

  @Test
  public void testHandler_onDelete_doesNotOverwriteExistingTerminalPhase_inPostFinishWindow() {
    sparkAppInfo.setState( SparkAppHandle.State.FINISHED );

    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );
    listener.stopAfterDelay();

    handler.onDelete( createPod( "Running", SPARK_APP_SELECTOR ), false );

    assertEquals( SparkAppHandle.State.FINISHED.name(), sparkAppInfo.getState().getName() );
  }

  @Test
  public void testHandler_onDelete_doesNotOverwriteFailedPhase_inPostFinishWindow() {
    sparkAppInfo.setState( SparkAppHandle.State.FAILED );

    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );
    listener.stopAfterDelay();

    handler.onDelete( createPod( "Running", SPARK_APP_SELECTOR ), false );

    assertEquals( SparkAppHandle.State.FAILED.name(), sparkAppInfo.getState().getName() );
  }

  @Test
  public void testHandler_onDelete_isIgnored_whenNotInPostFinishWindow() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );

    handler.onDelete( createPod( "Running", SPARK_APP_SELECTOR ), false );

    assertNull( "State must remain null when onDelete is ignored outside post-finish window",
      sparkAppInfo.getState() );

    listener.stop();
  }

  // =========================================================================
  // ResourceEventHandler — null pod
  // =========================================================================

  @Test
  public void testHandler_onAdd_nullPod_doesNotThrow() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );

    handler.onAdd( null );

    assertNull( sparkAppInfo.getAppId() );
    assertNull( sparkAppInfo.getState() );

    listener.stop();
  }

  // =========================================================================
  // Events after stop are ignored
  // =========================================================================

  @Test
  public void testHandler_afterStop_isIgnored() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );
    listener.stop();

    handler.onAdd( createPod( "Running", SPARK_APP_SELECTOR ) );

    assertNull( "Events after stop must be ignored", sparkAppInfo.getAppId() );
    assertNull( sparkAppInfo.getState() );
  }

  // =========================================================================
  // inform() throws — stops listener
  // =========================================================================

  @SuppressWarnings( "unchecked" )
  @Test
  public void testStart_stopsListener_whenInformThrowsIllegalStateException() {
    when( mockFiltered.inform( any() ) )
      .thenThrow( new IllegalStateException( "KubernetesClient is not initialized" ) );

    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    listener.start();

    assertFalse( "Listener must stop on IllegalStateException from inform", listener.isRunning() );
  }

  // =========================================================================
  // Phase unchanged — no duplicate update
  // =========================================================================

  @Test
  public void testHandler_samePhase_doesNotCreateDuplicateState() {
    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );

    handler.onAdd( createPod( "Running", SPARK_APP_SELECTOR ) );
    handler.onUpdate( null, createPod( "Pending", SPARK_APP_SELECTOR ) );

    assertNotNull( sparkAppInfo.getState() );
    assertEquals( SparkAppHandle.State.SUBMITTED.name(), sparkAppInfo.getState().getName() );

    listener.stop();
  }

  // =========================================================================
  // pendingCancels — cancel race condition (Window B)
  // =========================================================================

  @Test
  public void testHandler_onAdd_deletesPodsByLabel_whenPendingCancelContainsRequestId() {
    Set<String> pendingCancels = new java.util.HashSet<>();
    pendingCancels.add( REQUEST_ID );

    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false, pendingCancels );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );

    Pod pod = createPod( "Pending", SPARK_APP_SELECTOR );
    handler.onAdd( pod );

    // Must delete by label selector (all pods with this request-id) not just the specific pod.
    // This ensures executor pods (not watched by the informer in cluster mode) are also deleted.
    // withLabel is also called once by start() for the informer setup — use atLeast(1).
    verify( mockNamespacedPods, org.mockito.Mockito.atLeast( 1 ) )
      .withLabel( KubernetesPodStatusListener.LABEL_REQUEST_ID, REQUEST_ID );
    verify( mockFiltered ).delete();
    // State and appId must not be updated — handleAddedOrModified returns early after delete
    assertNull( sparkAppInfo.getState() );
    assertNull( sparkAppInfo.getAppId() );

    listener.stop();
  }

  @Test
  public void testHandler_onAdd_doesNotDelete_whenPendingCancelDoesNotContainRequestId() {
    Set<String> pendingCancels = new java.util.HashSet<>();
    pendingCancels.add( "some-other-request-id" );

    KubernetesPodStatusListener listener = createListener( REQUEST_ID, sparkAppInfo, false, pendingCancels );
    ResourceEventHandler<Pod> handler = startAndCaptureHandler( listener );

    handler.onAdd( createPod( "Running", SPARK_APP_SELECTOR ) );

    // Normal path — no delete, state and appId should be set
    assertEquals( SPARK_APP_SELECTOR, sparkAppInfo.getAppId() );
    assertNotNull( sparkAppInfo.getState() );

    listener.stop();
  }

  // =========================================================================
  // Helper: create Pod objects
  // =========================================================================

  private Pod createPod( String phase, String sparkAppSelector ) {
    Pod pod = new Pod();
    ObjectMeta metadata = new ObjectMeta();
    Map<String, String> labels = new HashMap<>();
    if ( sparkAppSelector != null ) {
      labels.put( "spark-app-selector", sparkAppSelector );
    }
    metadata.setLabels( labels );
    pod.setMetadata( metadata );

    PodStatus status = new PodStatus();
    if ( phase != null ) {
      status.setPhase( phase );
    }
    pod.setStatus( status );

    return pod;
  }

  private Pod createPodNoLabels( String phase ) {
    Pod pod = new Pod();
    ObjectMeta metadata = new ObjectMeta();
    metadata.setLabels( new HashMap<>() );
    pod.setMetadata( metadata );

    PodStatus status = new PodStatus();
    if ( phase != null ) {
      status.setPhase( phase );
    }
    pod.setStatus( status );

    return pod;
  }

  private Pod createPodNoPhase( String sparkAppSelector ) {
    Pod pod = new Pod();
    ObjectMeta metadata = new ObjectMeta();
    Map<String, String> labels = new HashMap<>();
    if ( sparkAppSelector != null ) {
      labels.put( "spark-app-selector", sparkAppSelector );
    }
    metadata.setLabels( labels );
    pod.setMetadata( metadata );

    pod.setStatus( new PodStatus() );

    return pod;
  }
}
