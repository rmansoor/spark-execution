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
import java.util.ArrayList;
import java.util.List;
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
 * The driver's PDI folder (plugins, the executor assembly): with {@code databricks.launch.stage.*} the daemon stages
 * the bundle on a volume ({@link StagedBundles}), and each run's cluster gets the staged init script, which unpacks it
 * in {@value #PDI_DIR} on every node, the staged driver jar as its first library, and the class path and JVM options
 * for that folder (as in the S1 kit). Without staging, the libraries and the folder are the administrator's. A real
 * classic cluster still has to confirm the layout (spike S1).
 */
public class DatabricksLaunchStrategy implements SparkLaunchStrategy {
  private static final Logger LOG = LoggerFactory.getLogger( DatabricksLaunchStrategy.class );
  static final String LICENSE_ENV = "HELIX_LICENSE";
  /** Where the staged init script unpacks the bundle on each node. */
  static final String PDI_DIR = "/databricks/pdi";
  /**
   * The job's main class when the bundle is staged. Databricks starts the driver with the runtime's class path
   * (/databricks/jars) and does not apply spark.driver.extraClassPath to it, so this class opens PDI's lib and plugin
   * folders in a class loader of their own and runs the configured main class (sparkAppClass) in it.
   */
  static final String ISOLATED_MAIN = "com.crosswalkdata.di.engine.spark.driver.IsolatedDriverMain";
  /** The driver's and executors' JVM options for the unpacked folder; Kettle needs these packages open on Java 17. */
  static final String JAVA_OPTIONS = "-DarchiveDirNameExecutor=" + PDI_DIR + "/pdi-spark-executor -DKETTLE_HOME=/tmp"
    + java.util.stream.Stream.of( "java.lang", "java.util", "java.lang.reflect", "java.net", "java.io", "java.nio",
      "sun.nio.ch", "sun.net.www.protocol.jar", "java.util.concurrent" )
    .map( p -> " --add-opens=java.base/" + p + "=ALL-UNNAMED" ).collect( java.util.stream.Collectors.joining() );

  /** The staged bundle for a run; null source = no staging. */
  public interface BundleSource {
    ArtifactStager.StagedBundle get() throws IOException;
  }

  private final ApplicationProperties config;
  private final DatabricksLaunchSettings settings;
  private final DatabricksRuns runs;
  private final ExecutionRequestUtil executionRequestUtil;
  private final ScheduledExecutorService scheduler;
  private final long pollSeconds;
  private final int maxPollFailures;
  private final BundleSource bundles;

  public DatabricksLaunchStrategy( ApplicationProperties config, DatabricksLaunchSettings settings, DatabricksRuns runs,
                                   ExecutionRequestUtil executionRequestUtil, ScheduledExecutorService scheduler,
                                   long pollSeconds, int maxPollFailures ) {
    this( config, settings, runs, executionRequestUtil, scheduler, pollSeconds, maxPollFailures, null );
  }

  public DatabricksLaunchStrategy( ApplicationProperties config, DatabricksLaunchSettings settings, DatabricksRuns runs,
                                   ExecutionRequestUtil executionRequestUtil, ScheduledExecutorService scheduler,
                                   long pollSeconds, int maxPollFailures, BundleSource bundles ) {
    this.config = config;
    this.settings = settings;
    this.runs = runs;
    this.executionRequestUtil = executionRequestUtil;
    this.scheduler = scheduler;
    this.pollSeconds = pollSeconds;
    this.maxPollFailures = maxPollFailures;
    this.bundles = bundles;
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

  /** The runs/submit body for a request; stages the bundle first when staging is set. Public for tests. */
  public ObjectNode submitRequest( ExecutionRequest executionRequest ) throws IOException {
    String requestId = executionRequest.getRequestId();
    String name = StringUtils.defaultIfBlank( executionRequestUtil.getTransformationName( executionRequest ),
      "PDI transformation" );
    Map<String, String> env = new LinkedHashMap<>();
    if ( StringUtils.isNotBlank( config.getLicenseActivation() ) ) {
      env.put( LICENSE_ENV, config.getLicenseActivation().trim() );
    }
    // S2: the driver's callback token is only a secret-scope reference here; Databricks fills it in on the cluster
    if ( settings.getDriverTokenSecret() != null ) {
      env.put( com.crosswalkdata.di.engine.spark.daemon.DriverToken.ENV, settings.getDriverTokenSecret() );
    }
    if ( settings.getClusterLogVolume() != null ) {
      // the driver copies its own log files there too (DriverLogCopier): a run killed by its limit keeps its logs
      env.put( "PDI_DRIVER_LOG_VOLUME", settings.getClusterLogVolume() + "/driver/" + requestId );
    }
    if ( settings.getDriverCa() != null ) {
      env.put( com.crosswalkdata.di.engine.spark.daemon.DriverToken.CA_ENV, settings.getDriverCa() );
    }
    Map<String, String> sparkConf = new LinkedHashMap<>();
    List<String> libraries = new ArrayList<>();
    List<String> initScripts = new ArrayList<>();
    String mainClass = config.getSparkAppClass();
    if ( bundles != null ) {
      ArtifactStager.StagedBundle staged = bundles.get();
      libraries.add( staged.getDriverJar() );
      initScripts.add( staged.getInitScript() );
      sparkConf.put( "spark.driver.extraJavaOptions", "-Dpdi.isolated.main=" + mainClass + " " + JAVA_OPTIONS );
      sparkConf.put( "spark.executor.extraJavaOptions", JAVA_OPTIONS );
      env.put( "KETTLE_HOME", "/tmp" );
      mainClass = ISOLATED_MAIN;
    }
    libraries.addAll( settings.getLibraries() );
    return DatabricksSubmitRequest.build( settings, name + " (" + requestId + ")", mainClass,
      SparkLauncherStrategy.driverArguments( config, requestId ), sparkConf, env, requestId, libraries, initScripts );
  }
}
