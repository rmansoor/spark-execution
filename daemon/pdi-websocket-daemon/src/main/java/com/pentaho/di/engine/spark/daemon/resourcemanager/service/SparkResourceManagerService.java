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

import com.pentaho.di.engine.spark.daemon.rest.v1.response.SparkAppInfo;
import com.pentaho.di.engine.spark.daemon.session.RequestData;
import org.apache.spark.launcher.SparkAppHandle;

/**
 * Abstracts resource-manager-specific behaviour so that core daemon classes
 * ({@code RequestInfoConverter}, {@code SessionTrackerHistory}, {@code RequestServerEndpoint})
 * remain ignorant of which Spark resource manager (local, YARN, Spark standalone, Kubernetes)
 * is in use.
 * <p>
 * A Spring {@code @Configuration} bean selects the concrete implementation at startup
 * based on the configured {@code sparkMaster} property:
 * <ul>
 *   <li>{@link DefaultSparkResourceManagerService} — local, Spark standalone</li>
 *   <li>{@link YarnSparkResourceManagerService} — YARN ({@code sparkMaster=yarn})</li>
 *   <li>{@link KubernetesSparkResourceManagerService} — Kubernetes (URL scheme: {@code k8s://})</li>
 * </ul>
 *
 * @author Hoth Team
 */
public interface SparkResourceManagerService {

  /**
   * Resolves the {@link SparkAppInfo} to use for a given request.
   * <p>
   * The default implementation simply returns {@code defaultSparkAppInfo} (the value
   * obtained from the {@code SparkAppHandle}). Kubernetes overrides this to return the
   * live-updated instance held in {@code RequestData} instead.
   *
   * @param requestData        the request data for the current request
   * @param defaultSparkAppInfo the SparkAppInfo derived from the SparkAppHandle (may be null)
   * @return the SparkAppInfo to attach to the response
   */
  SparkAppInfo resolveSparkAppInfo( RequestData requestData, SparkAppInfo defaultSparkAppInfo );

  /**
   * Performs any resource-manager-specific setup immediately after Spark is launched.
   * <p>
   * Called by {@code RequestServerEndpoint} only after both Window-A cancel checks have passed
   * (pre-submit and post-launch), so this method can assume the submitted job is live.
   * <p>
   * For Kubernetes this creates a {@code SparkAppInfo}, starts a
   * {@code KubernetesPodStatusListener} (which establishes Window-B coverage: cancels that
   * arrive after spark-submit but before any pod is scheduled are handled on first pod arrival),
   * and registers a Kubernetes-aware {@code SparkAppHandle.Listener}.
   * For all other resource managers this is a no-op.
   *
   * @param requestData    the request data to enrich with resource-manager artifacts
   * @param sparkAppHandle the handle returned by spark-submit
   * @param requestId      the unique request identifier
   */
  void postSparkLaunch( RequestData requestData, SparkAppHandle sparkAppHandle, String requestId );

  /**
   * Returns {@code true} when a {@link SparkAppHandle.Listener} has already been registered
   * on the {@code SparkAppHandle} by this resource manager (e.g. during
   * {@link #postSparkLaunch}), so that callers do not register a duplicate.
   *
   * @param requestData the request data to inspect
   * @return {@code true} if a listener is already in place
   */
  boolean isListenerAlreadyRegistered( RequestData requestData );

  /**
   * Adds resource-manager-specific Spark configuration properties.
   * <p>
   * For Kubernetes this adds pod labels for request-id-based pod identification.
   * For all other resource managers this is a no-op.
   *
   * @param sparkProperties the mutable map of Spark properties to enrich
   * @param requestId       the unique request identifier
   */
  default void enrichSparkProperties( java.util.Map<String, String> sparkProperties, String requestId ) {
    // No additional Spark properties required by default.
  }

  /**
   * Cleans up any resource-manager-specific state associated with a request.
   * <p>
   * For Kubernetes this removes the per-request {@link SparkAppInfo} from the internal map.
   * For other resource managers this is a no-op.
   * <p>
   * Called when a request is removed after expiration to prevent indefinite memory growth
   * in long-running daemons.
   *
   * @param requestId the unique request identifier to clean up
   */
  default void cleanupRequest( String requestId ) {
    // No cleanup required by default.
  }

  /**
   * Cancels a running Spark job.
   * <p>
   * The mechanism varies by resource manager:
   * <ul>
   *   <li><b>YARN</b>: uses {@code YarnClient.killApplication(appId)}</li>
   *   <li><b>Kubernetes</b>: deletes all pods labelled with {@code requestId} via label selector.
   *       Registers {@code requestId} in a {@code pendingCancels} set <em>before</em> the
   *       delete attempt to cover Window B: if the cancel arrives after spark-submit but before
   *       any pod is scheduled, {@code KubernetesPodStatusListener} detects the pending entry on
   *       first pod arrival and deletes the pod (plus all executor siblings) immediately.</li>
   *   <li><b>Local/Standalone</b>: calls {@code handle.kill()}</li>
   * </ul>
   *
   * <p>The caller is responsible for extracting the relevant arguments before calling:
   * <ul>
   *   <li>For active requests: {@code appId} from {@code handle.getAppId()}, {@code handle} from {@code RequestData}</li>
   *   <li>For history/orphaned requests: {@code appId} from {@code RequestInfo.sparkApp.appId}, {@code handle} is {@code null}</li>
   * </ul>
   *
   * @param requestId the unique request identifier; always non-null; used by K8s label selector
   * @param appId     the Spark application ID; non-null for YARN; null on K8s (SPARK-27426) and local history path
   * @param handle    the {@link SparkAppHandle}; non-null for active requests; null for history/orphaned path
   * @throws CancelRequestException if the cancel operation fails
   */
  void cancelRequest( String requestId, String appId, SparkAppHandle handle ) throws CancelRequestException;
}

