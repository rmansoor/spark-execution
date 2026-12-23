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
import com.pentaho.di.engine.spark.daemon.config.MessageLoader;
import com.pentaho.di.engine.spark.daemon.resourcemanager.kubernetes.KubernetesSparkUtils;
import com.pentaho.di.engine.spark.daemon.resourcemanager.kubernetes.KubernetesSparkAppInfoListener;
import com.pentaho.di.engine.spark.daemon.resourcemanager.kubernetes.KubernetesPodStatusListener;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.SparkAppInfo;
import com.pentaho.di.engine.spark.daemon.session.RequestData;
import com.pentaho.di.engine.spark.daemon.validation.ValidatorHelper;
import io.fabric8.kubernetes.api.model.StatusDetails;
import io.fabric8.kubernetes.client.KubernetesClient;
import org.apache.spark.launcher.SparkAppHandle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Kubernetes {@link SparkResourceManagerService} implementation.
 * <p>
 * On Kubernetes, {@code SparkAppHandle.getAppId()} always returns {@code null}
 * (<a href="https://issues.apache.org/jira/browse/SPARK-27426">SPARK-27426</a>).
 * This implementation compensates by starting a {@link KubernetesPodStatusListener}
 * that watches the Kubernetes Fabric8 informer API for real-time pod name and phase updates,
 * and by registering a {@link KubernetesSparkAppInfoListener} that maps the unreliable
 * handle states to correct terminal behaviour.
 *
 * @author Hoth Team
 * @see <a href="https://issues.apache.org/jira/browse/SPARK-27426">SPARK-27426</a>
 */
public class KubernetesSparkResourceManagerService implements SparkResourceManagerService {

  private static final Logger LOG = LoggerFactory.getLogger( KubernetesSparkResourceManagerService.class );
  private static final MessageLoader MESSAGE_LOADER = new MessageLoader( KubernetesSparkResourceManagerService.class );

  private static final String MSG_NULL_PARAMS = "KubernetesSparkResourceManagerService.PostSparkLaunchNullParams";
  private static final String MSG_NULL_REQUEST_ID = "KubernetesSparkResourceManagerService.NullRequestId";
  private static final String MSG_INFORMER_STARTED = "KubernetesSparkResourceManagerService.InformerStarted";
  private static final String MSG_INFORMER_STOPPED = "KubernetesSparkResourceManagerService.InformerStopped";
  private static final String MSG_CANCELLING = "KubernetesSparkResourceManagerService.Cancelling";
  private static final String MSG_NO_PODS_FOUND = "KubernetesSparkResourceManagerService.NoPodsFound";
  private static final String MSG_PODS_DELETED = "KubernetesSparkResourceManagerService.PodsDeleted";

  /**
   * Kubernetes pod label key for driver pod identification via the informer.
   * Used to filter and identify Spark driver pods during the watch operation.
   */
  static final String SPARK_EXECUTOR_ENV_KETTLE_HOME = "spark.executorEnv.KETTLE_HOME";
  static final String SPARK_KUBERNETES_DRIVER_ENV_KETTLE_HOME = "spark.kubernetes.driverEnv.KETTLE_HOME";
  /** Writable in every container. Kettle creates {@code .kettle} under it. */
  static final String POD_KETTLE_HOME = "/tmp";

  private static final String SPARK_KUBERNETES_DRIVER_LABEL_REQUEST_ID = "spark.kubernetes.driver.label.spark-execution-request-id";

  /**
   * Kubernetes pod label key for executor pod identification via the informer.
   * Used to filter and identify Spark executor pods during the watch operation.
   */
  private static final String SPARK_KUBERNETES_EXECUTOR_LABEL_REQUEST_ID = "spark.kubernetes.executor.label.spark-execution-request-id";

  /** Spark property that controls which Kubernetes namespace pods are launched in. */
  static final String SPARK_KUBERNETES_NAMESPACE = "spark.kubernetes.namespace";

  /** Default Kubernetes namespace used when no explicit namespace is configured. */
  static final String DEFAULT_NAMESPACE = "default";

  private final ApplicationProperties config;
  private final KubernetesSparkUtils kubernetesSparkUtils;

  /**
   * Composite holder for per-request Kubernetes state: the live-updated {@link SparkAppInfo}
   * and its associated {@link KubernetesPodStatusListener}. Used for proper resource cleanup.
   */
  private record KubernetesRequestState( SparkAppInfo sparkAppInfo, KubernetesPodStatusListener podStatusListener ) {
  }

  /**
   * Per-request Kubernetes state map. Keyed by request ID, holds live-updated {@link SparkAppInfo}
   * and {@link KubernetesPodStatusListener} for lifecycle management and resource cleanup.
   */
  private final ConcurrentMap<String, KubernetesRequestState> requestStateByRequestId = new ConcurrentHashMap<>();

  /**
   * Cancel race condition (Window B): request IDs for which cancel was requested after
   * {@code spark-submit} returned but before Kubernetes applied the pod label.
   * {@link KubernetesPodStatusListener} checks this set in {@code onAdd} and deletes any
   * matching pod on arrival, so the job never reaches RUNNING.
   * Entries are removed in {@link #cleanupRequest}.
   */
  private final Set<String> pendingCancels = Collections.newSetFromMap( new ConcurrentHashMap<>() );

  public KubernetesSparkResourceManagerService( ApplicationProperties config, KubernetesSparkUtils kubernetesSparkUtils ) {
    this.config = config;
    this.kubernetesSparkUtils = kubernetesSparkUtils;
  }

  /**
   * Returns the live-updated {@link SparkAppInfo} for the given request, or falls back to the default.
   * On Kubernetes, {@code SparkAppHandle.getAppId()} is always {@code null} (SPARK-27426).
   *
   * @param requestData         Request data object
   * @param defaultSparkAppInfo Default Spark application info
   * @return Live-updated SparkAppInfo if present, otherwise the default
   */
  @Override
  public SparkAppInfo resolveSparkAppInfo( RequestData requestData, SparkAppInfo defaultSparkAppInfo ) {
    if ( requestData == null ) {
      return defaultSparkAppInfo;
    }
    String requestId = requestData.getRequestID();
    if ( requestId == null ) {
      return defaultSparkAppInfo;
    }
    KubernetesRequestState state = requestStateByRequestId.get( requestId );
    return state != null ? state.sparkAppInfo() : defaultSparkAppInfo;
  }

  /**
   * Creates Kubernetes-specific artifacts after spark-submit:
   * <ul>
   *   <li>Stores a {@link SparkAppInfo} instance for live updates</li>
   *   <li>Starts a {@link KubernetesPodStatusListener} to stream pod name and phase; the listener
   *       holds a reference to the shared {@code pendingCancels} set, which provides Window-B
   *       coverage: if a cancel arrives after spark-submit but before any pod is scheduled, the
   *       pending entry is detected on first pod arrival and all pods for the request are deleted
   *       immediately via label selector.</li>
   *   <li>Registers a {@link KubernetesSparkAppInfoListener} on the {@code SparkAppHandle}</li>
   * </ul>
   *
   * @param requestData    Request data object
   * @param sparkAppHandle Spark application handle
   * @param requestId      Unique request ID
   */
  @Override
  public void postSparkLaunch( RequestData requestData, SparkAppHandle sparkAppHandle, String requestId ) {
    // Defensive: validate all required parameters before starting any resources
    if ( requestData == null || requestId == null || sparkAppHandle == null ) {
      LOG.atWarn().log( MESSAGE_LOADER.get( MSG_NULL_PARAMS ) );
      return;
    }

    String canonicalRequestId = requestData.getRequestID();
    if ( canonicalRequestId == null ) {
      LOG.atWarn().log( MESSAGE_LOADER.get( MSG_NULL_REQUEST_ID ) );
      return;
    }

    boolean clusterMode = ValidatorHelper.isClusterMode( config.getSparkDeployMode() );

    SparkAppInfo sparkAppInfo = new SparkAppInfo();

    // Informer: streams pod name and phase for display
    KubernetesPodStatusListener podStatusListener = new KubernetesPodStatusListener(
        canonicalRequestId, sparkAppInfo, config, clusterMode, pendingCancels, kubernetesSparkUtils );
    podStatusListener.start();

    // Store both the SparkAppInfo and the listener in the composite state object
    // so that cleanupRequest can properly stop the listener and release resources
    KubernetesRequestState requestState = new KubernetesRequestState( sparkAppInfo, podStatusListener );
    requestStateByRequestId.put( canonicalRequestId, requestState );

    // SparkAppHandle listener: drives job completion and stops the pod-status listener when a terminal state fires
    sparkAppHandle.addListener( new KubernetesSparkAppInfoListener( sparkAppInfo, podStatusListener ) );

    LOG.atDebug().log( MESSAGE_LOADER.get( MSG_INFORMER_STARTED, canonicalRequestId, clusterMode ) );
  }

  /**
   * Returns true if a Kubernetes pod status listener is already registered for the given request.
   *
   * @param requestData Request data object
   * @return true if listener is registered, false otherwise
   */
  @Override
  public boolean isListenerAlreadyRegistered( RequestData requestData ) {
    if ( requestData == null ) {
      return false;
    }
    String requestId = requestData.getRequestID();
    if ( requestId == null ) {
      return false;
    }
    return requestStateByRequestId.containsKey( requestId );
  }

  /**
   * Adds Kubernetes pod labels for request ID identification via the informer.
   *
   * @param sparkProperties Spark properties map
   * @param requestId       Unique request ID
   */
  @Override
  public void enrichSparkProperties( java.util.Map<String, String> sparkProperties, String requestId ) {
    sparkProperties.put( SPARK_KUBERNETES_DRIVER_LABEL_REQUEST_ID, requestId );
    sparkProperties.put( SPARK_KUBERNETES_EXECUTOR_LABEL_REQUEST_ID, requestId );
    // Kettle needs a writable KETTLE_HOME. The user of the official Spark image has no home directory
    // (HOME=/nonexistent), so Kettle fails to start in a pod. A value set by the user is kept.
    sparkProperties.putIfAbsent( SPARK_EXECUTOR_ENV_KETTLE_HOME, POD_KETTLE_HOME );
    sparkProperties.putIfAbsent( SPARK_KUBERNETES_DRIVER_ENV_KETTLE_HOME, POD_KETTLE_HOME );
  }

  /**
   * Removes the per-request Kubernetes state and stops the associated pod-status listener.
   * Prevents resource leaks and indefinite memory growth in long-running daemons.
   *
   * @param requestId Unique request ID
   */
  @Override
  public void cleanupRequest( String requestId ) {
    if ( requestId == null ) {
      return;
    }
    pendingCancels.remove( requestId );
    KubernetesRequestState state = requestStateByRequestId.remove( requestId );
    if ( state != null && state.podStatusListener() != null ) {
      state.podStatusListener().stop();
      LOG.atDebug().log( MESSAGE_LOADER.get( MSG_INFORMER_STOPPED, requestId ) );
    }
  }

  /**
   * {@inheritDoc}
   * <p>
   * Deletes all Spark pods (driver + executors) for the given request using a label selector.
   * The label {@code spark-execution-request-id=requestId} is applied to all pods at submit
   * time via {@link #enrichSparkProperties}, so it is always present regardless of whether
   * the Kubernetes informer has resolved a pod name yet.
   * <p>
   * This approach works for both active and history/orphaned requests, and in both client and
   * cluster deploy modes (in client mode only executor pods are present in the cluster).
   * <p>
   * The {@code appId} and {@code handle} parameters are unused on Kubernetes since
   * {@code SparkAppHandle.getAppId()} always returns {@code null} (SPARK-27426).
   * <p>
   * Window B (race condition): the {@code requestId} is added to {@code pendingCancels} before
   * the pod-delete attempt. If no pods are found yet ({@link NoResourcesToCancelException}), the
   * entry is intentionally retained so that {@link KubernetesPodStatusListener#handleAddedOrModified}
   * can delete pods that arrive later. For all other failures (infrastructure errors, client
   * exceptions) the entry is removed immediately to avoid suppressing future pod-state updates.
   */
  @Override
  public void cancelRequest( String requestId, String appId, SparkAppHandle handle ) throws CancelRequestException {
    if ( requestId == null ) {
      throw new IllegalArgumentException( "requestId must not be null for Kubernetes cancel" );
    }

    // Cancel race condition (Window B): register as pending before the pod-delete attempt so that
    // KubernetesPodStatusListener.onAdd() can handle a pod arriving after cancelRequest() runs
    // but before it is labeled.
    pendingCancels.add( requestId );

    String namespace = resolveNamespace();
    LOG.atDebug().log( MESSAGE_LOADER.get( MSG_CANCELLING, requestId, namespace ) );

    try ( KubernetesClient kubernetesClient = kubernetesSparkUtils.createKubernetesClient( config, namespace ) ) {
      deleteRequestPods( kubernetesClient, namespace, requestId );
    } catch ( NoResourcesToCancelException e ) {
      // Window B: no pods exist yet but may arrive shortly. Keep requestId in pendingCancels
      // so KubernetesPodStatusListener.handleAddedOrModified() can delete them on arrival.
      // Cleanup happens via the normal WebSocket-close lifecycle when the job completes.
      throw e;
    } catch ( Exception e ) {
      // Cancel failed due to an infrastructure error — the pod-delete was not attempted or did
      // not complete. Remove from pendingCancels to avoid indefinitely suppressing pod-state
      // updates for this request in the listener.
      pendingCancels.remove( requestId );
      throw new CancelRequestException(
        "Failed to cancel K8s request '" + requestId + "' in namespace '" + namespace + "'", e );
    }

    // Pods deleted successfully — stop the informer and release all resources.
    cleanupRequest( requestId );
  }

  /**
   * Deletes all pods labelled with {@code requestId} and logs the outcome.
   * Package-private to allow test subclasses to verify the call without mocking Fabric8 generics.
   *
   * @throws NoResourcesToCancelException if no pods matched the label selector (job already
   *                                      completed or previously cancelled)
   */
  void deleteRequestPods( KubernetesClient client, String namespace, String requestId )
      throws NoResourcesToCancelException {
    List<StatusDetails> deleted = client.pods()
      .inNamespace( namespace )
      .withLabel( KubernetesPodStatusListener.LABEL_REQUEST_ID, requestId )
      .delete();

    if ( deleted.isEmpty() ) {
      LOG.atDebug().log( MESSAGE_LOADER.get( MSG_NO_PODS_FOUND, KubernetesPodStatusListener.LABEL_REQUEST_ID, requestId, namespace ) );
      throw new NoResourcesToCancelException(
        "No K8s pods found for requestId '" + requestId + "' in namespace '" + namespace + "'" );
    }

    LOG.atInfo().log( MESSAGE_LOADER.get( MSG_PODS_DELETED, deleted.size(), KubernetesPodStatusListener.LABEL_REQUEST_ID, requestId, namespace ) );
  }

  /**
   * Resolves the Kubernetes namespace in which Spark pods will be created and managed.
   * <p>
   * The namespace is read from the {@code spark.kubernetes.namespace} property in
   * {@code application.properties}. If the property is absent or blank, {@code "default"}
   * is returned, which matches the Kubernetes cluster default and preserves backwards
   * compatibility with deployments that do not configure an explicit namespace.
   * <p>
   * This value is used for both pod deletion (cancel) and client construction, so it must
   * be consistent with the namespace configured in the Kubernetes cluster and passed to
   * {@code spark-submit} at job submission time.
   *
   * @return the configured namespace, or {@code "default"} if none is set
   */
  private String resolveNamespace() {
    var sparkProps = config.userDefinedSparkProperties();
    if ( sparkProps != null ) {
      String ns = sparkProps.get( SPARK_KUBERNETES_NAMESPACE );
      if ( ns != null && !ns.isBlank() ) {
        return ns;
      }
    }
    return DEFAULT_NAMESPACE;
  }
}
