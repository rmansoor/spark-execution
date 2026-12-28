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

package com.pentaho.di.engine.spark.daemon.databricks;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import com.pentaho.di.engine.spark.daemon.spark.ExecutionRequestUtil;
import com.pentaho.di.engine.spark.daemon.spark.SparkLaunchStrategy;
import com.pentaho.di.engine.spark.daemon.spark.SparkLauncherStrategy;
import org.apache.commons.lang3.StringUtils;
import org.apache.spark.launcher.SparkAppHandle;
import org.pentaho.di.engine.api.remote.ExecutionRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Launches an execution request as a Databricks one-time run (CWDI-292): {@code runs/submit} with a new job cluster
 * that runs the PDI Spark driver ({@link DatabricksSubmitRequest}), then a {@link DatabricksAppHandle} that polls the
 * run. The driver connects back to the daemon over the websocket as on any other cluster, so the daemon's
 * {@code websocketURL} must be reachable from the Databricks cluster (design 6.5).
 * <p>
 * Not covered yet: how the driver gets its PDI folder (plugins, the executor assembly) on the cluster. On YARN and
 * Kubernetes that is spark.archives or the image; on Databricks {@link ArtifactStager} (CWDI-293) puts the bundle,
 * the driver jar and an init script on a volume, but this strategy does not call it or add the init script yet, and
 * a real classic cluster has to confirm the layout (spike S1).
 */
public class DatabricksLaunchStrategy implements SparkLaunchStrategy {
  private static final Logger LOG = LoggerFactory.getLogger( DatabricksLaunchStrategy.class );
  static final String LICENSE_ENV = "HELIX_LICENSE";

  private final ApplicationProperties config;
  private final DatabricksLaunchSettings settings;
  private final DatabricksRuns runs;
  private final ExecutionRequestUtil executionRequestUtil;
  private final ScheduledExecutorService scheduler;
  private final long pollSeconds;
  private final int maxPollFailures;

  public DatabricksLaunchStrategy( ApplicationProperties config, DatabricksLaunchSettings settings, DatabricksRuns runs,
                                   ExecutionRequestUtil executionRequestUtil, ScheduledExecutorService scheduler,
                                   long pollSeconds, int maxPollFailures ) {
    this.config = config;
    this.settings = settings;
    this.runs = runs;
    this.executionRequestUtil = executionRequestUtil;
    this.scheduler = scheduler;
    this.pollSeconds = pollSeconds;
    this.maxPollFailures = maxPollFailures;
  }

  @Override public SparkAppHandle launch( ExecutionRequest executionRequest ) throws IOException {
    ObjectNode request = submitRequest( executionRequest );
    long runId = runs.submit( request );
    LOG.info( "Databricks run {} submitted for request {} (profile {})", runId, executionRequest.getRequestId(),
      settings.getProfile() );
    DatabricksAppHandle handle = new DatabricksAppHandle( runId, runs, maxPollFailures );
    handle.startPolling( scheduler, pollSeconds, TimeUnit.SECONDS );
    return handle;
  }

  /** The runs/submit body for a request. Public for tests. */
  public ObjectNode submitRequest( ExecutionRequest executionRequest ) {
    String requestId = executionRequest.getRequestId();
    String name = StringUtils.defaultIfBlank( executionRequestUtil.getTransformationName( executionRequest ),
      "PDI transformation" );
    Map<String, String> env = new LinkedHashMap<>();
    if ( StringUtils.isNotBlank( config.getLicenseActivation() ) ) {
      env.put( LICENSE_ENV, config.getLicenseActivation().trim() );
    }
    return DatabricksSubmitRequest.build( settings, name + " (" + requestId + ")", config.getSparkAppClass(),
      SparkLauncherStrategy.driverArguments( config, requestId ), Map.of(), env, requestId );
  }
}
