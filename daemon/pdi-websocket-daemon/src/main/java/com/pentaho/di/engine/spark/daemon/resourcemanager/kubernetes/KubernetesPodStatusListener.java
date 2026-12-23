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
import com.pentaho.di.engine.spark.daemon.config.MessageLoader;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.SparkAppInfo;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.informers.ResourceEventHandler;
import io.fabric8.kubernetes.client.informers.SharedIndexInformer;
import org.apache.spark.SparkConf;
import org.apache.spark.launcher.SparkAppHandle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Uses the Fabric8 {@link SharedIndexInformer} API to watch Kubernetes pod events in real time
 * and keeps {@link SparkAppInfo} up to date with the app id and current phase for display purposes.
 * <p>
 * Opens a Fabric8 pod informer on the configured namespace, filtered by the
 * {@code spark-execution-request-id} label set on pods during spark-submit.
 * <b>In cluster mode, an additional {@code spark-role=driver} label selector is applied so that
 * only the driver pod is monitored instead of all executor pods.</b>
 * <ul>
 *   <li>This is done because in cluster mode, the driver pod is the authoritative source for job status:
 *     <ul>
 *       <li>Driver pods are the last to finish, so monitoring them gives accurate job completion status.</li>
 *       <li>Executor pods may finish earlier, but the driver pod's lifecycle reflects the true end of the job.</li>
 *     </ul>
 *   </li>
 *   <li>Research and Spark documentation recommend using the driver pod for accurate results in cluster mode.</li>
 *   <li>In client mode, Kubernetes does not manage the driver pod (it runs outside the cluster), so only executor pods exist.</li>
 * </ul>
 * </p>
 * <p>
 * Kubernetes pod phases are mapped to {@link org.apache.spark.launcher.SparkAppHandle.State}:
 * <ul>
 *   <li>Kubernetes "Pending" → {@link org.apache.spark.launcher.SparkAppHandle.State#SUBMITTED}</li>
 *   <li>Kubernetes "Running" → {@link org.apache.spark.launcher.SparkAppHandle.State#RUNNING}</li>
 *   <li>Kubernetes "Succeeded" → {@link org.apache.spark.launcher.SparkAppHandle.State#FINISHED}</li>
 *   <li>Kubernetes "Failed" → {@link org.apache.spark.launcher.SparkAppHandle.State#FAILED}</li>
 * </ul>
 * </p>
 * <p>
 * Events are delivered via a {@link ResourceEventHandler} callback:
 * <ul>
 *   <li>{@code onAdd} / {@code onUpdate} — sets the app id from the pod's
 *       {@code spark-app-selector} label on first sighting, then updates
 *       {@code SparkAppInfo} state with the mapped pod phase.</li>
 *   <li>{@code onDelete} — when in the post-finish window, sets state to
 *       {@link org.apache.spark.launcher.SparkAppHandle.State#FINISHED} as a fallback
 *       if no terminal phase was already set, then stops the listener. Outside the
 *       post-finish window the event is ignored.</li>
 * </ul>
 * </p>
 * <p>
 * The Informer handles reconnection and LIST+WATCH automatically — no manual reconnect
 * logic is required. If the watch stream drops, the Informer re-lists from the API server
 * to catch any events missed during the gap before resuming the watch.
 * </p>
 *
 * @author Hoth Team
 */
public class KubernetesPodStatusListener {

  private static final Logger LOG = LoggerFactory.getLogger( KubernetesPodStatusListener.class );
  private static final MessageLoader MESSAGE_LOADER = new MessageLoader( KubernetesPodStatusListener.class );

  private static final String MSG_MISSING_PARAMS = "KubernetesPodStatusListener.MissingParameters";
  private static final String MSG_ALREADY_RUNNING = "KubernetesPodStatusListener.AlreadyRunning";
  private static final String MSG_CLIENT_INITIALIZED = "KubernetesPodStatusListener.ClientInitialized";
  private static final String MSG_CLIENT_INIT_FAILED = "KubernetesPodStatusListener.ClientInitFailed";
  private static final String MSG_INFORMER_OPEN_FAILED = "KubernetesPodStatusListener.InformerOpenFailed";
  private static final String MSG_STARTED = "KubernetesPodStatusListener.Started";
  private static final String MSG_STOPPING = "KubernetesPodStatusListener.Stopping";
  private static final String MSG_INFORMER_STOPPED = "KubernetesPodStatusListener.InformerStopped";
  private static final String MSG_CLIENT_CLOSED = "KubernetesPodStatusListener.ClientClosed";
  private static final String MSG_STOPPED = "KubernetesPodStatusListener.Stopped";
  private static final String MSG_JOB_FINISHED = "KubernetesPodStatusListener.JobFinished";
  private static final String MSG_POST_FINISH_EXPIRED = "KubernetesPodStatusListener.PostFinishWindowExpired";
  private static final String MSG_POD_CANCELLED_ON_ARRIVAL = "KubernetesPodStatusListener.PodCancelledOnArrival";
  private static final String MSG_POD_DELETE_FAILED = "KubernetesPodStatusListener.PodDeleteFailed";
  private static final String MSG_APP_ID_SET = "KubernetesPodStatusListener.AppIdSet";
  private static final String MSG_POD_TERMINAL_PHASE = "KubernetesPodStatusListener.PodTerminalPhase";
  private static final String MSG_POD_DELETED_POST_FINISH = "KubernetesPodStatusListener.PodDeletedPostFinish";
  private static final String MSG_DELETED_EVENT_IGNORED = "KubernetesPodStatusListener.DeletedEventIgnored";
  private static final String MSG_PHASE_UPDATED = "KubernetesPodStatusListener.PhaseUpdated";
  private static final String MSG_POST_FINISH_WINDOW = "KubernetesPodStatusListener.PostFinishWindow";

  // Pod label written by spark-submit; used as the label selector
  public static final String LABEL_REQUEST_ID = "spark-execution-request-id";
  private static final String LABEL_SPARK_ROLE = "spark-role";
  private static final String SPARK_ROLE_DRIVER = "driver";
  private static final String DEFAULT_NAMESPACE = "default";

  /**
   * Base prefix for all Spark Kubernetes configuration properties.
   * Used to filter and identify Kubernetes-specific Spark configurations.
   */
  private static final String SPARK_KUBERNETES_PREFIX = "spark.kubernetes";

  /**
   * Spark property name for specifying the Kubernetes namespace where Spark applications should be deployed.
   * Example: {@code spark.kubernetes.namespace=my-namespace}
   */
  private static final String SPARK_KUBERNETES_NAMESPACE_PROPERTY = SPARK_KUBERNETES_PREFIX + ".namespace";

  private static final String KUBERNETES_PHASE_PENDING = "Pending";
  private static final String KUBERNETES_PHASE_RUNNING = "Running";
  private static final String KUBERNETES_PHASE_SUCCEEDED = "Succeeded";
  private static final String KUBERNETES_PHASE_FAILED = "Failed";

  // Label key for the Spark application selector (used to extract app ID from pod labels)
  private static final String FIELD_SPARK_APP_SELECTOR = "spark-app-selector";

  private final String requestId;
  private final SparkAppInfo sparkAppInfo;
  private final ApplicationProperties config;
  private final boolean clusterMode;

  /**
   * Cancel race condition (Window B): request IDs for which cancel was registered before their
   * driver pod arrived. Shared with
   * {@link com.pentaho.di.engine.spark.daemon.resourcemanager.service.KubernetesSparkResourceManagerService}.
   * When {@code onAdd} fires, if this request's ID is present the pod is deleted immediately
   * (cancel raced with pod creation).
   */
  private final Set<String> pendingCancels;
  private final KubernetesSparkUtils kubernetesSparkUtils;

  private KubernetesClient kubernetesClient;
  private SharedIndexInformer<Pod> informer;

  private final AtomicBoolean stopped = new AtomicBoolean( false );
  private volatile boolean started = false;

  /**
   * Set to {@code true} once the spark-submit process exits with code 0.
   * The Informer keeps running for the duration configured in application.properties
   * (property: {@code request.status.kubernetes.finish.window}, default: 30 seconds)
   * so that executor pods have time to transition to Succeeded state.
   */
  private volatile boolean jobFinished = false;

  /**
   * Creates a new listener for the given request.
   *
   * @param requestId      the request ID used as the pod label selector value
   * @param sparkAppInfo   the {@link SparkAppInfo} instance to update with app id and phase
   * @param config         application properties (used to resolve Kubernetes namespace)
   * @param clusterMode    when {@code true}, the informer is filtered to the driver pod only
   * @param pendingCancels       shared set of request IDs whose cancel arrived before pod creation;
   *                             this listener deletes matching pods on arrival (cancel race condition fix, Window B)
   * @param kubernetesSparkUtils utility for creating the {@link KubernetesClient} and building {@link org.apache.spark.SparkConf}
   */
  public KubernetesPodStatusListener( String requestId, SparkAppInfo sparkAppInfo,
                                      ApplicationProperties config, boolean clusterMode,
                                      Set<String> pendingCancels, KubernetesSparkUtils kubernetesSparkUtils ) {
    this.requestId = requestId;
    this.sparkAppInfo = sparkAppInfo;
    this.config = config;
    this.clusterMode = clusterMode;
    this.pendingCancels = pendingCancels;
    this.kubernetesSparkUtils = kubernetesSparkUtils;
  }

  /**
   * Starts the Fabric8 pod informer.
   * <p>
   * Creates a {@link ScheduledExecutorService} for the post-finish timeout, initializes
   * the {@link KubernetesClient} from {@code ~/.kube/config}, then starts a
   * {@link SharedIndexInformer} that handles reconnection automatically.
   * Has no effect if any required parameter ({@code requestId}, {@code sparkAppInfo},
   * or {@code config}) is {@code null}.
   * Safe to call multiple times — only the first call creates the scheduler and opens the informer.
   * </p>
   */
  public void start() {
    if ( requestId == null || sparkAppInfo == null || config == null ) {
      LOG.atWarn().log( MESSAGE_LOADER.get( MSG_MISSING_PARAMS ) );
      return;
    }

    if ( started && !stopped.get() ) {
      LOG.atDebug().log( MESSAGE_LOADER.get( MSG_ALREADY_RUNNING, requestId ) );
      return;
    }

    started = true;

    // Only create the client if not already injected (e.g. via test helper)
    if ( kubernetesClient == null ) {
      try {
        kubernetesClient = kubernetesSparkUtils.createKubernetesClient( config, getNamespace() );
        LOG.atDebug().log( MESSAGE_LOADER.get( MSG_CLIENT_INITIALIZED, requestId, getNamespace() ) );
      } catch ( Exception e ) {
        LOG.atError().setCause( e ).log( MESSAGE_LOADER.get( MSG_CLIENT_INIT_FAILED, requestId ) );
        stop();
        return;
      }
    }

    // Build the label-filtered query, adding spark-role=driver in cluster mode
    try {
      var query = kubernetesClient.pods()
        .inNamespace( getNamespace() )
        .withLabel( LABEL_REQUEST_ID, requestId );
      if ( clusterMode ) {
        query = query.withLabel( LABEL_SPARK_ROLE, SPARK_ROLE_DRIVER );
      }

      // The Informer does an initial LIST then opens a watch stream.
      // On disconnect it automatically re-lists and re-opens the watch stream — no manual reconnect needed.
      informer = query.inform( new ResourceEventHandler<>() {
        @Override public void onAdd( Pod pod ) {
          handleAddedOrModified( pod );
        }
        @Override public void onUpdate( Pod ignored, Pod pod ) {
          handleAddedOrModified( pod );
        }
        @Override public void onDelete( Pod pod, boolean finalStateUnknown ) {
          handleDeleted();
        }
      } );
    } catch ( Exception e ) {
      LOG.atError().setCause( e ).log( MESSAGE_LOADER.get( MSG_INFORMER_OPEN_FAILED, requestId ) );
      stop();
      return;
    }

    LOG.atDebug().log( MESSAGE_LOADER.get( MSG_STARTED, requestId, clusterMode ) );
  }

  /**
   * Builds a {@link org.apache.spark.SparkConf} from the user-defined Spark properties in
   * {@code application.properties}. This passes authentication properties
   * (e.g. OAuth token, CA cert) to the factory.
   * @deprecated Use {@link KubernetesSparkUtils#createKubernetesClient} directly.
   */
  @Deprecated
  SparkConf buildSparkConf() {
    return kubernetesSparkUtils.buildSparkConfFromProperties( config );
  }

  /**
   * Stops the Informer and shuts down the background scheduler.
   * Safe to call multiple times — only the first call has any effect.
   */
  public void stop() {
    if ( stopped.compareAndSet( false, true ) ) {
      LOG.atDebug().log( MESSAGE_LOADER.get( MSG_STOPPING, requestId ) );
      if ( informer != null ) {
        informer.stop();
        informer = null;
        LOG.atDebug().log( MESSAGE_LOADER.get( MSG_INFORMER_STOPPED, requestId ) );
      }
      if ( kubernetesClient != null ) {
        kubernetesClient.close();
        kubernetesClient = null;
        LOG.atDebug().log( MESSAGE_LOADER.get( MSG_CLIENT_CLOSED, requestId ) );
      }
      LOG.atDebug().log( MESSAGE_LOADER.get( MSG_STOPPED, requestId ) );
    }
  }

  /**
   * Signals that the spark-submit process exited successfully (exit code 0).
   * <p>
   * The Informer is kept running for the duration configured in application.properties
   * (property: {@code request.status.kubernetes.finish.window}, default: 30 seconds)
   * so that executor pods have time to transition to
   * {@link org.apache.spark.launcher.SparkAppHandle.State#FINISHED}. If a terminal phase
   * arrives before the window expires, the listener stops immediately. If the window
   * expires first, the phase is set to {@link org.apache.spark.launcher.SparkAppHandle.State#FINISHED}
   * as a fallback and the listener stops.
   * </p>
   */
  public void stopAfterDelay() {
    long postFinishWindowSeconds = getPostFinishWindowSeconds();
    LOG.atDebug().log( MESSAGE_LOADER.get( MSG_JOB_FINISHED, requestId, postFinishWindowSeconds ) );
    jobFinished = true;

    ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor( r -> {
      Thread t = new Thread( r, this.getClass().getSimpleName() + requestId );
      t.setDaemon( true );
      return t;
    } );

    if ( !scheduler.isShutdown() ) {
      scheduler.schedule( () -> {
        if ( !stopped.get() ) {
          LOG.atDebug().log( MESSAGE_LOADER.get( MSG_POST_FINISH_EXPIRED, requestId, SparkAppHandle.State.FINISHED ) );
          updatePhase( SparkAppHandle.State.FINISHED );
          scheduler.shutdownNow();
          stop();
        }
      }, postFinishWindowSeconds, TimeUnit.SECONDS );
    }
  }

  /**
   * Returns {@code true} if the Informer is currently running and processing events.
   *
   * @return {@code true} if the listener is running
   */
  public boolean isRunning() {
    return started && !stopped.get();
  }

  // ---------------------------------------------------------------------------
  // Internal — event handling
  // ---------------------------------------------------------------------------

  /**
   * Handles {@code ADDED} and {@code MODIFIED} inform events.
   * <p>
   * On first sighting, sets the app ID from the {@code spark-app-selector} pod label.
   * Then updates the pod phase. Stops the informer immediately when a terminal phase
   * arrives during the post-finish window.
   * <p>
   * Cancel race condition (Window B): if the request ID is in {@code pendingCancels},
   * cancel was registered before this pod existed — all pods for this request are deleted
   * immediately via label selector (including executor pods not watched by this informer
   * in cluster mode).
   *
   * @param pod the Kubernetes pod from the inform event
   */
  private void handleAddedOrModified( Pod pod ) {
    if ( stopped.get() || pod == null ) {
      return;
    }

    // Cancel race condition (Window B): cancel was registered before this pod existed; delete it on arrival.
    // Delete by label selector (not just this specific pod) to also remove executor pods, which are
    // not watched by this informer in cluster mode (filtered to spark-role=driver) and would
    // otherwise survive, causing a subsequent cancel call to find them and return SUCCESS instead of
    // ALREADY_TERMINAL.
    if ( pendingCancels.contains( requestId ) ) {
      LOG.atInfo().log( MESSAGE_LOADER.get( MSG_POD_CANCELLED_ON_ARRIVAL, requestId ) );
      try {
        kubernetesClient.pods()
          .inNamespace( getNamespace() )
          .withLabel( LABEL_REQUEST_ID, requestId )
          .delete();
      } catch ( Exception e ) {
        LOG.atWarn().setCause( e ).log( MESSAGE_LOADER.get( MSG_POD_DELETE_FAILED, requestId ) );
      }
      return;
    }

    // Extract and set app ID from pod labels if not already set using Optional chaining
    if ( sparkAppInfo.getAppId() == null ) {
      Optional.ofNullable( pod.getMetadata() )
        .map( ObjectMeta::getLabels )
        .map( labels -> labels.get( FIELD_SPARK_APP_SELECTOR ) )
        .ifPresent( appID -> {
          LOG.atDebug().log( MESSAGE_LOADER.get( MSG_APP_ID_SET, appID, requestId ) );
          sparkAppInfo.setAppId( appID );
        } );
    }

    String k8sPhase = ( pod.getStatus() != null ) ? pod.getStatus().getPhase() : null;
    if ( k8sPhase != null ) {
      SparkAppHandle.State handleState = toHandleState( k8sPhase );
      updatePhase( handleState );
      if ( jobFinished && handleState.isFinal() ) {
        LOG.atDebug().log( MESSAGE_LOADER.get( MSG_POD_TERMINAL_PHASE, handleState, requestId ) );
        stop();
      }
    }
  }

  /**
   * Handles {@code DELETED} inform events.
   * In the post-finish window, falls back to {@link org.apache.spark.launcher.SparkAppHandle.State#FINISHED}
   * if no terminal phase was already recorded, then stops the informer.
   * Outside the post-finish window the event is ignored — job completion is driven by
   * the spark-submit process exit code.
   */
  private void handleDeleted() {
    if ( stopped.get() ) {
      return;
    }
    if ( jobFinished ) {
      SparkAppInfo.State current = sparkAppInfo.getState();
      if ( current == null || !current.getIsFinal() ) {
        LOG.atDebug().log( MESSAGE_LOADER.get( MSG_POD_DELETED_POST_FINISH, requestId, SparkAppHandle.State.FINISHED ) );
        updatePhase( SparkAppHandle.State.FINISHED );
      }
      stop();
    } else {
      LOG.atDebug().log( MESSAGE_LOADER.get( MSG_DELETED_EVENT_IGNORED, requestId ) );
    }
  }

  /**
   * Maps a Kubernetes pod phase string to the closest {@link SparkAppHandle.State}.
   *
   * <table>
   *   <tr><th>Kubernetes phase</th><th>SparkAppHandle.State</th></tr>
   *   <tr><td>Pending</td><td>SUBMITTED</td></tr>
   *   <tr><td>Running</td><td>RUNNING</td></tr>
   *   <tr><td>Succeeded</td><td>FINISHED</td></tr>
   *   <tr><td>Failed</td><td>FAILED</td></tr>
   *   <tr><td>(other/null)</td><td>UNKNOWN</td></tr>
   * </table>
   */
  private static SparkAppHandle.State toHandleState( String k8sPhase ) {
    if ( k8sPhase == null ) {
      return SparkAppHandle.State.UNKNOWN;
    }
    return switch ( k8sPhase ) {
      case KUBERNETES_PHASE_PENDING -> SparkAppHandle.State.SUBMITTED;
      case KUBERNETES_PHASE_RUNNING -> SparkAppHandle.State.RUNNING;
      case KUBERNETES_PHASE_SUCCEEDED -> SparkAppHandle.State.FINISHED;
      case KUBERNETES_PHASE_FAILED -> SparkAppHandle.State.FAILED;
      default -> SparkAppHandle.State.UNKNOWN;
    };
  }

  /**
   * Updates {@link SparkAppInfo} with the given {@link SparkAppHandle.State}.
   * Delegates to {@link SparkAppInfo#setState(SparkAppHandle.State)}, which derives
   * {@code name} and {@code isFinal} from the enum directly.
   * Has no effect if the state has not changed.
   *
   * @param newState the new application state
   */
  private void updatePhase( SparkAppHandle.State newState ) {
    SparkAppInfo.State current = sparkAppInfo.getState();
    LOG.atDebug().log( MESSAGE_LOADER.get( MSG_PHASE_UPDATED, requestId, current != null ? current.getName() : null, newState ) );
    sparkAppInfo.setState( newState );
  }

  // ---------------------------------------------------------------------------
  // Namespace
  // ---------------------------------------------------------------------------

  /**
   * Reads the post-finish window timeout from application.properties via ApplicationProperties.
   * ApplicationProperties handles loading from {@code request.status.kubernetes.finish.window}
   * with a default value of 30 seconds.
   *
   * @return the configured post-finish window in seconds
   */
  private long getPostFinishWindowSeconds() {
    long configured = config.getRequestStatusKubernetesFinishWindow();
    LOG.atDebug().log( MESSAGE_LOADER.get( MSG_POST_FINISH_WINDOW, configured ) );
    return configured;
  }

  private String getNamespace() {
    Map<String, String> sparkProps = config.userDefinedSparkProperties();
    if ( sparkProps != null ) {
      String ns = sparkProps.get( SPARK_KUBERNETES_NAMESPACE_PROPERTY );
      if ( ns != null && !ns.isBlank() ) {
        return ns;
      }
    }
    return DEFAULT_NAMESPACE;
  }

  // ---------------------------------------------------------------------------
  // Test helpers
  // ---------------------------------------------------------------------------

  /**
   * Overrides the {@link KubernetesClient} used for API calls. Visible for testing only.
   */
  void setKubernetesClient( KubernetesClient kubernetesClient ) {
    this.kubernetesClient = kubernetesClient;
  }
}
