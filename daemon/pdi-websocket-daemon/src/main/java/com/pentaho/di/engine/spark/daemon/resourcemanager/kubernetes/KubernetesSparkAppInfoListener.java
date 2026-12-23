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

import com.pentaho.di.engine.spark.daemon.config.MessageLoader;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.SparkAppInfo;
import org.apache.spark.launcher.SparkAppHandle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicReference;

/**
 * Kubernetes-specific {@link SparkAppHandle.Listener} that extends the default
 * {@link SparkAppInfo.SparkAppInfoListener} with Kubernetes state-mapping and pod-status-listener
 * lifecycle management.
 * <p>
 * <b>Background — SPARK-27426:</b>
 * On Kubernetes, {@code SparkAppHandle.getAppId()} always returns {@code null}
 * and state transitions are unreliable
 * (<a href="https://issues.apache.org/jira/browse/SPARK-27426">SPARK-27426</a>).
 * This listener therefore ignores the handle's {@code appId} (the pod name comes from the Watch API
 * via {@link KubernetesPodStatusListener}) and applies Kubernetes-specific logic to terminal states:
 * </p>
 * <ul>
 *   <li><b>Kubernetes-specific terminal states</b> ({@code FINISHED}, {@code LOST}, {@code FAILED},
 *       {@code KILLED}) — receive custom handling:
 *       <ul>
 *         <li>{@code FINISHED} / {@code LOST} — keep the Watch stream open briefly so the
 *             pod phase can propagate, then stop the pod-status listener.</li>
 *         <li>{@code FAILED} / {@code KILLED} — set the status to {@code Failed} immediately
 *             and stop the pod-status listener.</li>
 *       </ul>
 *   </li>
 *   <li><b>Non-terminal states</b> ({@code UNKNOWN}, {@code SUBMITTED}, {@code CONNECTED},
 *       {@code RUNNING}) — delegated to parent class for default handling. This ensures
 *       future Spark fixes to SPARK-27426 will automatically improve Kubernetes reliability
 *       without code changes.</li>
 * </ul>
 *
 * @author Hoth Team
 * @see <a href="https://issues.apache.org/jira/browse/SPARK-27426">SPARK-27426</a>
 */
public class KubernetesSparkAppInfoListener extends SparkAppInfo.SparkAppInfoListener {

  private static final Logger LOG = LoggerFactory.getLogger( KubernetesSparkAppInfoListener.class );
  private static final MessageLoader MESSAGE_LOADER = new MessageLoader( KubernetesSparkAppInfoListener.class );

  private static final String MSG_HANDLE_STATUS = "KubernetesSparkAppInfoListener.HandleStatus";
  private static final String MSG_FINISHED_KEEPING_WATCH_OPEN = "KubernetesSparkAppInfoListener.FinishedKeepingWatchOpen";
  private static final String MSG_LISTENER_ALREADY_STOPPED = "KubernetesSparkAppInfoListener.ListenerAlreadyStopped";
  private static final String MSG_SETTING_FAILED = "KubernetesSparkAppInfoListener.SettingFailed";

  private final AtomicReference<KubernetesPodStatusListener> podStatusListenerRef;

  /**
   * Creates a Kubernetes-aware listener.
   *
   * @param sparkAppInfo      the {@link SparkAppInfo} instance to update
   * @param podStatusListener the Watch API listener to stop when a terminal state fires
   */
  public KubernetesSparkAppInfoListener( SparkAppInfo sparkAppInfo, KubernetesPodStatusListener podStatusListener ) {
    super( sparkAppInfo );
    this.podStatusListenerRef = new AtomicReference<>( podStatusListener );
  }

  /**
   * On Kubernetes, only Kubernetes-specific terminal states ({@code FINISHED}, {@code LOST},
   * {@code FAILED}, {@code KILLED}) receive custom handling. All non-terminal states
   * ({@code UNKNOWN}, {@code SUBMITTED}, {@code CONNECTED}, {@code RUNNING}) are
   * delegated to the parent class for default handling.
   * <p>
   * <b>Rationale:</b> Currently, SparkAppHandle state transitions are unreliable in Kubernetes mode
   * (SPARK-27426), so the pod Watch API is the authoritative source. However, by delegating
   * non-terminal states instead of ignoring them, this code becomes future-proof: if Spark
   * fixes SPARK-27426, the Kubernetes listener will automatically benefit from reliable handle
   * state transitions without requiring code changes.
   * </p>
   *
   * @see <a href="https://issues.apache.org/jira/browse/SPARK-27426">SPARK-27426</a>
   */
  @Override
  public void stateChanged( SparkAppHandle appHandle ) {
    if ( getSparkAppInfo() == null || appHandle == null ) {
      return;
    }
    SparkAppHandle.State state = appHandle.getState();
    if ( state == null ) {
      return;
    }
    LOG.atDebug().log( MESSAGE_LOADER.get( MSG_HANDLE_STATUS, state ) );
    
    // Handle only Kubernetes-specific terminal cases; delegate everything else to parent
    // This ensures future Spark fixes to SPARK-27426 will automatically work
    if ( isKubernetesTerminalState( state ) ) {
      handleKubernetesStateChange( state );
    } else {
      super.stateChanged( appHandle );
    }
  }

  /**
   * Returns {@code true} if the state is a Kubernetes-specific terminal state that requires
   * custom handling (FINISHED, LOST, FAILED, KILLED). All other states (including
   * future Spark releases' new states) are delegated to the parent class.
   */
  private static boolean isKubernetesTerminalState( SparkAppHandle.State state ) {
    return state == SparkAppHandle.State.FINISHED
        || state == SparkAppHandle.State.LOST
        || state == SparkAppHandle.State.FAILED
        || state == SparkAppHandle.State.KILLED;
  }

  /**
   * On Kubernetes, {@code appId} comes from the pod name set by
   * {@link KubernetesPodStatusListener} via the Watch API — the handle's
   * {@code appId} is always {@code null} due to SPARK-27426 and must not
   * overwrite the pod name.
   *
   * @see <a href="https://issues.apache.org/jira/browse/SPARK-27426">SPARK-27426</a>
   */
  @Override
  public void infoChanged( SparkAppHandle appHandle ) {
    // appId on Kubernetes is the spark-app-id set by KubernetesPodStatusListener — do not overwrite.
    // State changes are handled in stateChanged().
  }

  // -------------------------------------------------------------------------
  //  Kubernetes state mapping
  // -------------------------------------------------------------------------

  /**
   * Routes Kubernetes-specific terminal state changes.
   * {@code FINISHED} and {@code LOST} trigger a delayed pod-status listener stop.
   * {@code FAILED} and {@code KILLED} set the status to {@code Failed} immediately.
   *
   * @param state a Kubernetes-specific terminal state (FINISHED, LOST, FAILED, or KILLED)
   */
  private void handleKubernetesStateChange( SparkAppHandle.State state ) {
    switch ( state ) {
      case FINISHED, LOST -> handleFinishedOrLost();
      case FAILED, KILLED -> handleFailedOrKilled( state );
      // isKubernetesTerminalState() ensures we only reach here with terminal states
    }
  }

  /**
   * Handles {@code FINISHED} and {@code LOST} in Kubernetes mode.
   * Keeps the Watch stream open briefly so executor pods can transition to
   * {@code Succeeded} before the pod-status listener shuts down.
   */
  private void handleFinishedOrLost() {
    KubernetesPodStatusListener podStatusListener = podStatusListenerRef.get();
    if ( isPodStatusListenerActive( podStatusListener ) ) {
      LOG.atDebug().log( MESSAGE_LOADER.get( MSG_FINISHED_KEEPING_WATCH_OPEN ) );
      podStatusListener.stopAfterDelay();
    } else {
      LOG.atDebug().log( MESSAGE_LOADER.get( MSG_LISTENER_ALREADY_STOPPED ) );
    }
  }

  /**
   * Handles {@code FAILED} and {@code KILLED} in Kubernetes mode.
   * Sets the application state to {@code Failed} immediately and stops the pod-status listener.
   *
   * @param state the terminal failure state (for logging)
   */
  private void handleFailedOrKilled( SparkAppHandle.State state ) {
    LOG.atDebug().log( MESSAGE_LOADER.get( MSG_SETTING_FAILED, state ) );
    applyFailedState();
    KubernetesPodStatusListener podStatusListener = podStatusListenerRef.get();
    if ( isPodStatusListenerActive( podStatusListener ) ) {
      podStatusListener.stop();
    }
  }

  /**
   * Checks if the pod status listener is active (not null and currently running).
   * This is a helper method to avoid repeating the null check and isRunning() call.
   *
   * @param podStatusListener the pod status listener to check
   * @return {@code true} if the listener is not null and currently running, {@code false} otherwise
   */
  private boolean isPodStatusListenerActive( KubernetesPodStatusListener podStatusListener ) {
    return podStatusListener != null && podStatusListener.isRunning();
  }

  /**
   * Sets the {@link SparkAppInfo} state to {@code Failed} (final).
   * Creates a new {@link SparkAppInfo.State} object if none exists yet, otherwise updates in place.
   */
  private void applyFailedState() {
    getSparkAppInfo().setState( SparkAppHandle.State.FAILED );
  }
}
