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

package com.pentaho.di.engine.spark.daemon.resourcemanager.service;

import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import com.pentaho.di.engine.spark.daemon.resourcemanager.kubernetes.KubernetesPodStatusListener;
import com.pentaho.di.engine.spark.daemon.resourcemanager.kubernetes.KubernetesSparkUtils;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.SparkAppInfo;
import com.pentaho.di.engine.spark.daemon.session.RequestData;
import io.fabric8.kubernetes.client.KubernetesClient;
import org.apache.spark.launcher.SparkAppHandle;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link KubernetesSparkResourceManagerService}.
 * <p>
 * Verifies the Kubernetes-specific resource manager behaviour:
 * per-request {@link SparkAppInfo} lifecycle, pod-label enrichment,
 * listener registration tracking, and request cleanup.
 *
 * @author Hoth Team
 */
public class KubernetesSparkResourceManagerServiceTest {

  private static final String REQUEST_ID   = "9405ac55-af12-4672-a9e9-b108b008f52f";
  private static final String OTHER_ID     = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";

  @Mock
  private ApplicationProperties config;

  @Mock
  private KubernetesSparkUtils kubernetesSparkUtils;

  private KubernetesSparkResourceManagerService service;

  @Before
  public void setUp() {
    MockitoAnnotations.openMocks( this );
    when( config.getSparkDeployMode() ).thenReturn( "client" );
    when( kubernetesSparkUtils.createKubernetesClient( any(), any() ) ).thenReturn( mock( KubernetesClient.class ) );
    service = new KubernetesSparkResourceManagerService( config, kubernetesSparkUtils );
  }

  // =========================================================================
  // resolveSparkAppInfo — before any launch
  // =========================================================================

  @Test
  public void resolveSparkAppInfo_returnsDefault_whenNoLaunchHasOccurred() {
    RequestData requestData = requestDataWithId( REQUEST_ID );
    SparkAppInfo defaultInfo = new SparkAppInfo( "app-1", SparkAppHandle.State.RUNNING );

    SparkAppInfo result = service.resolveSparkAppInfo( requestData, defaultInfo );

    assertSame( "Should fall back to defaultSparkAppInfo when no k8s entry exists", defaultInfo, result );
  }

  @Test
  public void resolveSparkAppInfo_returnsDefault_whenRequestDataIsNull() {
    SparkAppInfo defaultInfo = new SparkAppInfo( "app-1", SparkAppHandle.State.RUNNING );

    SparkAppInfo result = service.resolveSparkAppInfo( null, defaultInfo );

    assertSame( defaultInfo, result );
  }

  @Test
  public void resolveSparkAppInfo_returnsDefault_whenRequestIdIsNull() {
    RequestData requestData = requestDataWithId( null );
    SparkAppInfo defaultInfo = new SparkAppInfo( "app-1", SparkAppHandle.State.RUNNING );

    SparkAppInfo result = service.resolveSparkAppInfo( requestData, defaultInfo );

    assertSame( defaultInfo, result );
  }

  // =========================================================================
  // postSparkLaunch — basic guard conditions
  // =========================================================================

  @Test
  public void postSparkLaunch_doesNotRegister_whenRequestDataIsNull() {
    SparkAppHandle handle = mock( SparkAppHandle.class );

    service.postSparkLaunch( null, handle, REQUEST_ID );

    // Guard condition exits early — nothing was registered
    assertFalse( service.isListenerAlreadyRegistered( requestDataWithId( REQUEST_ID ) ) );
  }

  @Test
  public void postSparkLaunch_doesNotRegister_whenParameterRequestIdIsNull() {
    RequestData requestData = requestDataWithId( REQUEST_ID );
    SparkAppHandle handle = mock( SparkAppHandle.class );

    service.postSparkLaunch( requestData, handle, null );

    // Guard exits early when the parameter requestId is null — nothing is registered
    assertFalse( "Must not register when the requestId parameter is null",
      service.isListenerAlreadyRegistered( requestData ) );
  }

  @Test
  public void postSparkLaunch_doesNotRegister_whenRequestDataHasNullId() {
    RequestData requestData = requestDataWithId( null );
    SparkAppHandle handle = mock( SparkAppHandle.class );

    service.postSparkLaunch( requestData, handle, REQUEST_ID );

    assertFalse( "Should not register when requestData.getRequestID() is null",
      service.isListenerAlreadyRegistered( requestDataWithId( null ) ) );
  }

  @Test
  public void postSparkLaunch_doesNotRegister_whenSparkAppHandleIsNull() {
    RequestData requestData = requestDataWithId( REQUEST_ID );

    service.postSparkLaunch( requestData, null, REQUEST_ID );

    assertFalse( "Must not register when sparkAppHandle is null",
      service.isListenerAlreadyRegistered( requestData ) );
  }

  // =========================================================================
  // postSparkLaunch — listener registration
  // =========================================================================

  @Test
  public void postSparkLaunch_registersEntry_andIsListenerAlreadyRegisteredReturnsTrue() {
    RequestData requestData = requestDataWithId( REQUEST_ID );
    SparkAppHandle handle = mock( SparkAppHandle.class );

    assertFalse( "Listener should not be registered before launch",
      service.isListenerAlreadyRegistered( requestData ) );

    service.postSparkLaunch( requestData, handle, REQUEST_ID );

    assertTrue( "Listener should be registered after launch",
      service.isListenerAlreadyRegistered( requestData ) );
  }

  @Test
  public void postSparkLaunch_usesRequestDataId_asCanonicalKey() {
    // The parameter requestId can differ from requestData.getRequestID()
    // The canonical key must always be requestData.getRequestID()
    RequestData requestData = requestDataWithId( REQUEST_ID );
    SparkAppHandle handle = mock( SparkAppHandle.class );

    service.postSparkLaunch( requestData, handle, OTHER_ID );

    assertTrue( "Canonical key is requestData.getRequestID(), not the parameter",
      service.isListenerAlreadyRegistered( requestDataWithId( REQUEST_ID ) ) );
    assertFalse( "The parameter requestId alone must not register a distinct entry",
      service.isListenerAlreadyRegistered( requestDataWithId( OTHER_ID ) ) );
  }

  // =========================================================================
  // resolveSparkAppInfo — after launch
  // =========================================================================

  @Test
  public void resolveSparkAppInfo_returnsK8sInfo_afterLaunch() {
    RequestData requestData = requestDataWithId( REQUEST_ID );
    SparkAppHandle handle = mock( SparkAppHandle.class );
    SparkAppInfo defaultInfo = new SparkAppInfo( "handle-app-id", SparkAppHandle.State.RUNNING );

    service.postSparkLaunch( requestData, handle, REQUEST_ID );

    SparkAppInfo resolved = service.resolveSparkAppInfo( requestData, defaultInfo );

    assertNotNull( "Should return the k8s SparkAppInfo created during postSparkLaunch", resolved );
    // The k8s SparkAppInfo is a fresh instance — it should not be the default one
    assertFalse( "K8s SparkAppInfo must not be the defaultSparkAppInfo", resolved == defaultInfo );
  }

  @Test
  public void resolveSparkAppInfo_returnsDefault_forUnknownRequestId_afterOtherLaunch() {
    RequestData knownData   = requestDataWithId( REQUEST_ID );
    RequestData unknownData = requestDataWithId( OTHER_ID );
    SparkAppHandle handle = mock( SparkAppHandle.class );
    SparkAppInfo defaultInfo = new SparkAppInfo( "other-app", SparkAppHandle.State.RUNNING );

    service.postSparkLaunch( knownData, handle, REQUEST_ID );

    SparkAppInfo result = service.resolveSparkAppInfo( unknownData, defaultInfo );

    assertSame( "Unknown request ID should fall back to defaultSparkAppInfo", defaultInfo, result );
  }

  // =========================================================================
  // isListenerAlreadyRegistered — guard conditions
  // =========================================================================

  @Test
  public void isListenerAlreadyRegistered_returnsFalse_whenRequestDataIsNull() {
    assertFalse( service.isListenerAlreadyRegistered( null ) );
  }

  @Test
  public void isListenerAlreadyRegistered_returnsFalse_whenRequestIdIsNull() {
    assertFalse( service.isListenerAlreadyRegistered( requestDataWithId( null ) ) );
  }

  @Test
  public void isListenerAlreadyRegistered_returnsFalse_forUnregisteredId() {
    assertFalse( service.isListenerAlreadyRegistered( requestDataWithId( REQUEST_ID ) ) );
  }

  // =========================================================================
  // enrichSparkProperties
  // =========================================================================

  @Test
  public void enrichSparkProperties_setsAWritableKettleHomeForPods() {
    Map<String, String> props = new HashMap<>();

    service.enrichSparkProperties( props, REQUEST_ID );

    assertEquals( "/tmp", props.get( "spark.executorEnv.KETTLE_HOME" ) );
    assertEquals( "/tmp", props.get( "spark.kubernetes.driverEnv.KETTLE_HOME" ) );
  }

  @Test
  public void enrichSparkProperties_keepsAKettleHomeSetByTheUser() {
    Map<String, String> props = new HashMap<>();
    props.put( "spark.executorEnv.KETTLE_HOME", "/data/kettle" );
    props.put( "spark.kubernetes.driverEnv.KETTLE_HOME", "/data/kettle-driver" );

    service.enrichSparkProperties( props, REQUEST_ID );

    assertEquals( "/data/kettle", props.get( "spark.executorEnv.KETTLE_HOME" ) );
    assertEquals( "/data/kettle-driver", props.get( "spark.kubernetes.driverEnv.KETTLE_HOME" ) );
  }

  @Test
  public void enrichSparkProperties_addsDriverLabel() {
    Map<String, String> props = new HashMap<>();

    service.enrichSparkProperties( props, REQUEST_ID );

    String driverKey = "spark.kubernetes.driver.label." + KubernetesPodStatusListener.LABEL_REQUEST_ID;
    assertTrue( "Driver label must be present", props.containsKey( driverKey ) );
    assertEquals( REQUEST_ID, props.get( driverKey ) );
  }

  @Test
  public void enrichSparkProperties_addsExecutorLabel() {
    Map<String, String> props = new HashMap<>();

    service.enrichSparkProperties( props, REQUEST_ID );

    String executorKey = "spark.kubernetes.executor.label." + KubernetesPodStatusListener.LABEL_REQUEST_ID;
    assertTrue( "Executor label must be present", props.containsKey( executorKey ) );
    assertEquals( REQUEST_ID, props.get( executorKey ) );
  }

  @Test
  public void enrichSparkProperties_addsBothLabels_withCorrectRequestId() {
    Map<String, String> props = new HashMap<>();

    service.enrichSparkProperties( props, REQUEST_ID );

    // two request-id labels plus the two KETTLE_HOME defaults
    assertEquals( 4, props.size() );
    props.entrySet().stream().filter( e -> e.getKey().contains( ".label." ) )
      .forEach( e -> assertEquals( REQUEST_ID, e.getValue() ) );
  }

  @Test
  public void enrichSparkProperties_doesNotOverwriteExistingProperties() {
    Map<String, String> props = new HashMap<>();
    props.put( "spark.executor.memory", "4g" );

    service.enrichSparkProperties( props, REQUEST_ID );

    assertEquals( "4g", props.get( "spark.executor.memory" ) );
  }

  // =========================================================================
  // cleanupRequest
  // =========================================================================

  @Test
  public void cleanupRequest_removesEntry_afterLaunch() {
    RequestData requestData = requestDataWithId( REQUEST_ID );
    SparkAppHandle handle = mock( SparkAppHandle.class );

    service.postSparkLaunch( requestData, handle, REQUEST_ID );
    assertTrue( service.isListenerAlreadyRegistered( requestData ) );

    service.cleanupRequest( REQUEST_ID );

    assertFalse( "Entry must be removed after cleanupRequest", service.isListenerAlreadyRegistered( requestData ) );
  }

  @Test
  public void cleanupRequest_resolvesToDefault_afterCleanup() {
    RequestData requestData = requestDataWithId( REQUEST_ID );
    SparkAppHandle handle = mock( SparkAppHandle.class );
    SparkAppInfo defaultInfo = new SparkAppInfo( "fallback", SparkAppHandle.State.FINISHED );

    service.postSparkLaunch( requestData, handle, REQUEST_ID );
    service.cleanupRequest( REQUEST_ID );

    SparkAppInfo result = service.resolveSparkAppInfo( requestData, defaultInfo );

    assertSame( "After cleanup, resolveSparkAppInfo should return defaultSparkAppInfo", defaultInfo, result );
  }

  @Test
  public void cleanupRequest_isNoOp_forUnknownRequestId() {
    RequestData requestData = requestDataWithId( REQUEST_ID );
    SparkAppHandle handle = mock( SparkAppHandle.class );
    service.postSparkLaunch( requestData, handle, REQUEST_ID );

    service.cleanupRequest( "unknown-id" );

    // The registered entry must be unaffected
    assertTrue( "Registered entry must survive cleanup of an unrelated ID",
      service.isListenerAlreadyRegistered( requestData ) );
  }

  @Test
  public void cleanupRequest_isNoOp_whenNullRequestId() {
    RequestData requestData = requestDataWithId( REQUEST_ID );
    SparkAppHandle handle = mock( SparkAppHandle.class );
    service.postSparkLaunch( requestData, handle, REQUEST_ID );

    service.cleanupRequest( null );

    // The registered entry must be unaffected — null guard prevents NPE and skips removal
    assertTrue( "Registered entry must survive a null-ID cleanup call",
      service.isListenerAlreadyRegistered( requestData ) );
  }

  @Test
  public void cleanupRequest_onlyRemovesTargetedRequest() {
    RequestData data1 = requestDataWithId( REQUEST_ID );
    RequestData data2 = requestDataWithId( OTHER_ID );
    SparkAppHandle handle1 = mock( SparkAppHandle.class );
    SparkAppHandle handle2 = mock( SparkAppHandle.class );

    service.postSparkLaunch( data1, handle1, REQUEST_ID );
    service.postSparkLaunch( data2, handle2, OTHER_ID );

    service.cleanupRequest( REQUEST_ID );

    assertFalse( "Cleaned-up request must no longer be registered", service.isListenerAlreadyRegistered( data1 ) );
    assertTrue( "Unrelated request must still be registered", service.isListenerAlreadyRegistered( data2 ) );
  }

  // =========================================================================
  // Deploy-mode: cluster vs client
  // =========================================================================

  @Test
  public void postSparkLaunch_usesClusterMode_whenDeployModeIsCluster() {
    when( config.getSparkDeployMode() ).thenReturn( "cluster" );
    KubernetesSparkResourceManagerService clusterService =
      new KubernetesSparkResourceManagerService( config, kubernetesSparkUtils );

    RequestData requestData = requestDataWithId( REQUEST_ID );
    SparkAppHandle handle = mock( SparkAppHandle.class );

    // Should not throw and should register the listener
    clusterService.postSparkLaunch( requestData, handle, REQUEST_ID );

    assertTrue( clusterService.isListenerAlreadyRegistered( requestData ) );
  }

  @Test
  public void postSparkLaunch_usesClientMode_whenDeployModeIsClient() {
    when( config.getSparkDeployMode() ).thenReturn( "client" );
    KubernetesSparkResourceManagerService clientService =
      new KubernetesSparkResourceManagerService( config, kubernetesSparkUtils );

    RequestData requestData = requestDataWithId( REQUEST_ID );
    SparkAppHandle handle = mock( SparkAppHandle.class );

    clientService.postSparkLaunch( requestData, handle, REQUEST_ID );

    assertTrue( clientService.isListenerAlreadyRegistered( requestData ) );
  }

  // =========================================================================
  // helpers
  // =========================================================================

  private RequestData requestDataWithId( String id ) {
    RequestData requestData = mock( RequestData.class );
    when( requestData.getRequestID() ).thenReturn( id );
    return requestData;
  }

  // =========================================================================
  // cancelRequest
  // =========================================================================

  @Test( expected = IllegalArgumentException.class )
  public void cancelRequest_nullRequestId_throwsIllegalArgumentException() throws Exception {
    service.cancelRequest( null, "app-001", null );
  }

  @Test
  public void cancelRequest_success_deletesPodsViaLabelSelector() throws Exception {
    // Fabric8 generics prevent deep-stub mocking; override deleteRequestPods to capture args instead.
    String[] capturedNamespace = new String[ 1 ];
    String[] capturedRequestId = new String[ 1 ];
    KubernetesSparkResourceManagerService testService = new KubernetesSparkResourceManagerService( config, kubernetesSparkUtils ) {
      @Override
      void deleteRequestPods( KubernetesClient client, String namespace, String requestId )
          throws NoResourcesToCancelException {
        capturedNamespace[ 0 ] = namespace;
        capturedRequestId[ 0 ] = requestId;
      }
    };

    testService.cancelRequest( REQUEST_ID, "app-spark-001", null );

    assertEquals( KubernetesSparkResourceManagerService.DEFAULT_NAMESPACE, capturedNamespace[ 0 ] );
    assertEquals( REQUEST_ID, capturedRequestId[ 0 ] );
  }

  @Test
  public void cancelRequest_success_callsCleanupRequest_andUnregistersListener() throws Exception {
    RequestData requestData = requestDataWithId( REQUEST_ID );
    SparkAppHandle handle = mock( SparkAppHandle.class );
    KubernetesSparkResourceManagerService testService = new KubernetesSparkResourceManagerService( config, kubernetesSparkUtils ) {
      @Override
      void deleteRequestPods( KubernetesClient client, String namespace, String requestId )
          throws NoResourcesToCancelException { /* no-op */ }
    };

    testService.postSparkLaunch( requestData, handle, REQUEST_ID );
    assertTrue( "Listener must be registered before cancel", testService.isListenerAlreadyRegistered( requestData ) );

    testService.cancelRequest( REQUEST_ID, "app-001", null );

    assertFalse( "cleanupRequest must be called on success — listener must be unregistered",
      testService.isListenerAlreadyRegistered( requestData ) );
  }

  @Test
  public void cancelRequest_usesConfiguredNamespace_whenSet() throws Exception {
    java.util.Map<String, String> sparkProps = new java.util.HashMap<>();
    sparkProps.put( "spark.kubernetes.namespace", "production" );
    when( config.userDefinedSparkProperties() ).thenReturn( sparkProps );

    String[] capturedNamespace = new String[ 1 ];
    KubernetesSparkResourceManagerService testService = new KubernetesSparkResourceManagerService( config, kubernetesSparkUtils ) {
      @Override
      void deleteRequestPods( KubernetesClient client, String namespace, String requestId )
          throws NoResourcesToCancelException {
        capturedNamespace[ 0 ] = namespace;
      }
    };

    testService.cancelRequest( REQUEST_ID, null, null );

    assertEquals( "production", capturedNamespace[ 0 ] );
  }

  @Test( expected = CancelRequestException.class )
  public void cancelRequest_clientThrows_wrapsCancelRequestException() throws Exception {
    KubernetesClient mockClient = mock( KubernetesClient.class );
    when( mockClient.pods() ).thenThrow( new RuntimeException( "K8s API unavailable" ) );
    when( kubernetesSparkUtils.createKubernetesClient( any(), any() ) ).thenReturn( mockClient );
    KubernetesSparkResourceManagerService testService = new KubernetesSparkResourceManagerService( config, kubernetesSparkUtils );

    testService.cancelRequest( REQUEST_ID, "app-001", null );
  }

  @Test( expected = NoResourcesToCancelException.class )
  public void cancelRequest_noPodsDeleted_throwsNoResourcesToCancelException() throws Exception {
    KubernetesSparkResourceManagerService testService = new KubernetesSparkResourceManagerService( config, kubernetesSparkUtils ) {
      @Override
      void deleteRequestPods( KubernetesClient client, String namespace, String requestId )
          throws NoResourcesToCancelException {
        throw new NoResourcesToCancelException( "No pods found for " + requestId );
      }
    };

    testService.cancelRequest( REQUEST_ID, null, null );
  }
}

