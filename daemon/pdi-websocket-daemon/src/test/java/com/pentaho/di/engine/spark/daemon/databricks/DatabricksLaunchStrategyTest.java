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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import com.pentaho.di.engine.spark.daemon.spark.ExecutionRequestUtil;
import com.pentaho.di.engine.spark.daemon.spark.SparkLauncherStrategy;
import org.apache.spark.launcher.SparkAppHandle;
import org.junit.Before;
import org.junit.Test;
import org.pentaho.di.engine.api.remote.ExecutionRequest;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class DatabricksLaunchStrategyTest {
  private ApplicationProperties config;
  private ExecutionRequest request;
  private ExecutionRequestUtil util;
  private final Map<String, String> props = new HashMap<>();

  @Before
  public void setUp() {
    config = mock( ApplicationProperties.class );
    when( config.getSparkAppClass() ).thenReturn( "com.pentaho.di.engine.spark.driver.SparkWebSocketMain" );
    when( config.getWebsocketURL() ).thenReturn( "wss://ael.example.com:53001" );
    when( config.getDriverWebsocketMaxMessageBufferSize() ).thenReturn( 1024000 );
    when( config.getDriverSessionMaxLiving() ).thenReturn( "10m" );
    when( config.getDriverSessionMaxIdle() ).thenReturn( "5m" );
    when( config.getMaxRequestThreads() ).thenReturn( 10 );
    when( config.getDriverFirstRequestTimeout() ).thenReturn( "3m" );
    when( config.getDriverSessionMonitorTimeInterval() ).thenReturn( "2s" );
    when( config.getLicenseActivation() ).thenReturn( "{{secrets/pdi/license}}" );
    request = mock( ExecutionRequest.class );
    when( request.getRequestId() ).thenReturn( "req-1" );
    util = mock( ExecutionRequestUtil.class );
    when( util.getTransformationName( any() ) ).thenReturn( "taxi-s3-summary" );
    props.put( "databricks.launch.profile", "prod" );
    props.put( "databricks.launch.sparkVersion", "16.4.x-scala2.13" );
    props.put( "databricks.launch.nodeType", "i3.xlarge" );
    props.put( "databricks.launch.workers", "2" );
    props.put( "databricks.launch.libraries",
      "/Volumes/main/pdi/artifacts/pdi-spark-driver.jar, /Volumes/main/pdi/artifacts/kettle-core.jar" );
  }

  /** Records submits and answers runs/get with RUNNING. */
  static class RecordingRuns implements DatabricksRuns {
    final List<JsonNode> submitted = new ArrayList<>();

    @Override public long submit( JsonNode body ) {
      submitted.add( body );
      return 991;
    }

    @Override public DatabricksRunStatus status( long runId ) {
      return new DatabricksRunStatus( "RUNNING", null, null );
    }

    @Override public void cancel( long runId ) {
    }
  }

  private DatabricksLaunchStrategy strategy( DatabricksRuns runs, ScheduledExecutorService scheduler ) {
    return new DatabricksLaunchStrategy( config, DatabricksLaunchSettings.from( props ), runs, util, scheduler, 1, 3 );
  }

  @Test
  public void theSubmitRequestRunsTheDriverOnANewDedicatedJobCluster() throws IOException {
    ObjectNode body = strategy( new RecordingRuns(), null ).submitRequest( request );
    assertEquals( "taxi-s3-summary (req-1)", body.path( "run_name" ).asText() );
    assertEquals( "req-1", body.path( "idempotency_token" ).asText() );
    assertEquals( 7200, body.path( "timeout_seconds" ).asInt() );
    JsonNode task = body.path( "tasks" ).get( 0 );
    assertEquals( "pdi_transformation", task.path( "task_key" ).asText() );
    JsonNode cluster = task.path( "new_cluster" );
    assertEquals( "16.4.x-scala2.13", cluster.path( "spark_version" ).asText() );
    assertEquals( "i3.xlarge", cluster.path( "node_type_id" ).asText() );
    assertEquals( 2, cluster.path( "num_workers" ).asInt() );
    assertEquals( "SINGLE_USER", cluster.path( "data_security_mode" ).asText() );
    assertTrue( cluster.path( "policy_id" ).isMissingNode() );
    assertEquals( "the licence as a Databricks secret reference, resolved on the cluster", "{{secrets/pdi/license}}",
      cluster.path( "spark_env_vars" ).path( "HELIX_LICENSE" ).asText() );
    assertEquals( "/Volumes/main/pdi/artifacts/pdi-spark-driver.jar", task.path( "libraries" ).get( 0 ).path( "jar" ).asText() );
    assertEquals( "/Volumes/main/pdi/artifacts/kettle-core.jar", task.path( "libraries" ).get( 1 ).path( "jar" ).asText() );
    JsonNode jarTask = task.path( "spark_jar_task" );
    assertEquals( "com.pentaho.di.engine.spark.driver.SparkWebSocketMain", jarTask.path( "main_class_name" ).asText() );
    List<String> parameters = new ArrayList<>();
    jarTask.path( "parameters" ).forEach( p -> parameters.add( p.asText() ) );
    assertEquals( "the same arguments as with SparkLauncher", SparkLauncherStrategy.driverArguments( config, "req-1" ),
      parameters );
    assertEquals( "req-1", parameters.get( 0 ) );
    assertEquals( "wss://ael.example.com:53001/execution", parameters.get( 1 ) );
    assertFalse( "no staging, no init script", cluster.has( "init_scripts" ) );
    assertEquals( 0, cluster.path( "spark_conf" ).size() );
  }

  @Test
  public void withStagingTheClusterGetsTheInitScriptTheDriverJarAndTheFolderSettings() throws IOException {
    props.put( "databricks.launch.stage.volume", "/Volumes/main/pdi/artifacts" );
    props.put( "databricks.launch.stage.bundle", "/opt/pdi/pdi-spark-driver.zip" );
    props.put( "databricks.launch.stage.driverJar", "/opt/pdi/pdi-spark-driver.jar" );
    props.put( "databricks.launch.libraries", "/Volumes/main/pdi/artifacts/extra.jar" );
    String dir = "/Volumes/main/pdi/artifacts/bundles/00fb700351349f65";
    int[] calls = { 0 };
    DatabricksLaunchStrategy strategy = new DatabricksLaunchStrategy( config, DatabricksLaunchSettings.from( props ),
      new RecordingRuns(), util, null, 1, 3, () -> {
        calls[ 0 ]++;
        return new ArtifactStager.StagedBundle( "00fb700351349f65", dir, 0, 0 );
      } );
    JsonNode task = strategy.submitRequest( request ).path( "tasks" ).get( 0 );
    assertEquals( 1, calls[ 0 ] );
    JsonNode cluster = task.path( "new_cluster" );
    assertEquals( dir + "/pdi-init.sh", cluster.path( "init_scripts" ).get( 0 ).path( "volumes" ).path( "destination" )
      .asText() );
    assertEquals( 1, cluster.path( "init_scripts" ).size() );
    assertEquals( "the staged driver first, then the configured libraries", dir + "/pdi-spark-driver.jar",
      task.path( "libraries" ).get( 0 ).path( "jar" ).asText() );
    assertEquals( "/Volumes/main/pdi/artifacts/extra.jar", task.path( "libraries" ).get( 1 ).path( "jar" ).asText() );
    JsonNode conf = cluster.path( "spark_conf" );
    // Databricks does not apply extraClassPath to its driver: the isolated main opens PDI's folders itself
    assertTrue( conf.path( "spark.driver.extraClassPath" ).isMissingNode() );
    assertTrue( conf.path( "spark.executor.extraClassPath" ).isMissingNode() );
    assertEquals( "com.crosswalkdata.di.engine.spark.driver.IsolatedDriverMain",
      task.path( "spark_jar_task" ).path( "main_class_name" ).asText() );
    String options = conf.path( "spark.executor.extraJavaOptions" ).asText();
    assertEquals( "-Dpdi.isolated.main=com.pentaho.di.engine.spark.driver.SparkWebSocketMain " + options,
      conf.path( "spark.driver.extraJavaOptions" ).asText() );
    assertTrue( options, options.startsWith( "-DarchiveDirNameExecutor=/databricks/pdi/pdi-spark-executor -DKETTLE_HOME=/tmp " ) );
    assertTrue( options, options.contains( "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED" ) );
    assertEquals( "/tmp", cluster.path( "spark_env_vars" ).path( "KETTLE_HOME" ).asText() );
    assertEquals( "{{secrets/pdi/license}}", cluster.path( "spark_env_vars" ).path( "HELIX_LICENSE" ).asText() );
  }

  @Test
  public void zeroWorkersIsASingleNodeCluster() throws Exception {
    props.put( "databricks.launch.workers", "0" );
    DatabricksLaunchStrategy strategy = new DatabricksLaunchStrategy( config, DatabricksLaunchSettings.from( props ),
      new RecordingRuns(), util, null, 1, 3 );
    JsonNode cluster = strategy.submitRequest( request ).path( "tasks" ).get( 0 ).path( "new_cluster" );
    assertEquals( 0, cluster.path( "num_workers" ).asInt() );
    assertEquals( "singleNode", cluster.path( "spark_conf" ).path( "spark.databricks.cluster.profile" ).asText() );
    assertEquals( "local[*,4]", cluster.path( "spark_conf" ).path( "spark.master" ).asText() );
    assertEquals( "SingleNode", cluster.path( "custom_tags" ).path( "ResourceClass" ).asText() );
  }

  @Test
  public void clusterLogsGoToTheVolumeFolder() throws Exception {
    props.put( "databricks.launch.clusterLogVolume", "/Volumes/main/pdi/artifacts/logs" );
    DatabricksLaunchStrategy strategy = new DatabricksLaunchStrategy( config, DatabricksLaunchSettings.from( props ),
      new RecordingRuns(), util, null, 1, 3 );
    JsonNode cluster = strategy.submitRequest( request ).path( "tasks" ).get( 0 ).path( "new_cluster" );
    assertEquals( "/Volumes/main/pdi/artifacts/logs",
      cluster.path( "cluster_log_conf" ).path( "volumes" ).path( "destination" ).asText() );
    assertTrue( cluster.path( "spark_env_vars" ).path( "PDI_DRIVER_LOG_VOLUME" ).asText(),
      cluster.path( "spark_env_vars" ).path( "PDI_DRIVER_LOG_VOLUME" ).asText()
        .startsWith( "/Volumes/main/pdi/artifacts/logs/driver/" ) );
    props.put( "databricks.launch.clusterLogVolume", "dbfs:/logs" );
    try {
      DatabricksLaunchSettings.from( props );
      fail( "not a volume" );
    } catch ( IllegalArgumentException e ) {
      assertTrue( e.getMessage(), e.getMessage().contains( "clusterLogVolume" ) );
    }
  }

  @Test
  public void workersMeansNoSingleNodeSettings() throws Exception {
    props.put( "databricks.launch.workers", "2" );
    DatabricksLaunchStrategy strategy = new DatabricksLaunchStrategy( config, DatabricksLaunchSettings.from( props ),
      new RecordingRuns(), util, null, 1, 3 );
    JsonNode cluster = strategy.submitRequest( request ).path( "tasks" ).get( 0 ).path( "new_cluster" );
    assertTrue( cluster.path( "spark_conf" ).path( "spark.databricks.cluster.profile" ).isMissingNode() );
    assertTrue( cluster.path( "custom_tags" ).isMissingNode() );
  }

  @Test
  public void theDriverTokenIsOnlyASecretScopeReferenceInTheSubmit() throws Exception {
    props.put( "databricks.launch.driverTokenSecret", "{{secrets/pdi/daemon-token}}" );
    props.put( "databricks.launch.driverCa", "/Volumes/main/pdi/artifacts/daemon-ca.pem" );
    DatabricksLaunchStrategy strategy = new DatabricksLaunchStrategy( config, DatabricksLaunchSettings.from( props ),
      new RecordingRuns(), util, null, 1, 3 );
    JsonNode env = strategy.submitRequest( request ).path( "tasks" ).get( 0 ).path( "new_cluster" )
      .path( "spark_env_vars" );
    assertEquals( "{{secrets/pdi/daemon-token}}", env.path( "PDI_DAEMON_TOKEN" ).asText() );
    assertEquals( "/Volumes/main/pdi/artifacts/daemon-ca.pem", env.path( "PDI_DAEMON_CA" ).asText() );
  }

  @Test
  public void aPastedTokenIsRefusedAndNotRepeated() {
    props.put( "databricks.launch.driverTokenSecret", "s3cr3t-pasted-value" );
    try {
      DatabricksLaunchSettings.from( props );
      fail( "a literal token" );
    } catch ( IllegalArgumentException e ) {
      assertFalse( e.getMessage(), e.getMessage().contains( "s3cr3t-pasted-value" ) );
      assertTrue( e.getMessage(), e.getMessage().contains( "{{secrets/<scope>/<key>}}" ) );
    }
    props.put( "databricks.launch.driverTokenSecret", "{{secrets/pdi/daemon-token}}" );
    props.put( "databricks.launch.driverCa", "/tmp/ca.pem" );
    try {
      DatabricksLaunchSettings.from( props );
      fail( "a CA outside a volume" );
    } catch ( IllegalArgumentException e ) {
      assertTrue( e.getMessage(), e.getMessage().contains( "driverCa" ) );
    }
  }

  @Test
  public void aFailedStagingFailsTheLaunchBeforeAnySubmit() {
    props.put( "databricks.launch.stage.volume", "/Volumes/main/pdi/artifacts" );
    props.put( "databricks.launch.stage.bundle", "/opt/pdi/pdi-spark-driver.zip" );
    props.put( "databricks.launch.stage.driverJar", "/opt/pdi/pdi-spark-driver.jar" );
    RecordingRuns runs = new RecordingRuns();
    try {
      new DatabricksLaunchStrategy( config, DatabricksLaunchSettings.from( props ), runs, util, null, 1, 3, () -> {
        throw new IOException( "Upload of /Volumes/main/pdi/artifacts/bundles/x/READY failed after 3 tries" );
      } ).launch( request );
      fail( "expected an IOException" );
    } catch ( IOException e ) {
      assertTrue( e.getMessage().contains( "failed after 3 tries" ) );
    }
    assertEquals( 0, runs.submitted.size() );
  }

  @Test
  public void aPolicyIsUsedWhenSetAndNoLicenceMeansNoEnvironmentVariable() throws IOException {
    props.put( "databricks.launch.policyId", "ABC123" );
    when( config.getLicenseActivation() ).thenReturn( " " );
    ObjectNode body = strategy( new RecordingRuns(), null ).submitRequest( request );
    JsonNode cluster = body.path( "tasks" ).get( 0 ).path( "new_cluster" );
    assertEquals( "ABC123", cluster.path( "policy_id" ).asText() );
    assertFalse( cluster.path( "spark_env_vars" ).has( "HELIX_LICENSE" ) );
  }

  @Test
  public void launchSubmitsAndReturnsAPollingHandleForTheRun() throws Exception {
    RecordingRuns runs = new RecordingRuns();
    ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    try {
      SparkAppHandle handle = strategy( runs, scheduler ).launch( request );
      assertEquals( 1, runs.submitted.size() );
      assertEquals( "991", handle.getAppId() );
      for ( int i = 0; i < 100 && handle.getState() != SparkAppHandle.State.RUNNING; i++ ) {
        Thread.sleep( 20 );
      }
      assertEquals( SparkAppHandle.State.RUNNING, handle.getState() );
    } finally {
      scheduler.shutdownNow();
    }
  }

  @Test
  public void aFailedSubmitIsAnIOException() {
    try {
      strategy( new DatabricksRuns() {
        @Override public long submit( JsonNode body ) throws IOException {
          throw new IOException( "Databricks POST /api/2.2/jobs/runs/submit: HTTP 403 PERMISSION_DENIED" );
        }

        @Override public DatabricksRunStatus status( long runId ) {
          return null;
        }

        @Override public void cancel( long runId ) {
        }
      }, null ).launch( request );
      fail( "expected an IOException" );
    } catch ( IOException e ) {
      assertTrue( e.getMessage().contains( "PERMISSION_DENIED" ) );
    }
  }

  @Test
  public void settingsAreCheckedAtStart() {
    props.remove( "databricks.launch.nodeType" );
    expectInvalid( "databricks.launch.nodeType is required" );
    props.put( "databricks.launch.nodeType", "i3.xlarge" );
    props.put( "databricks.launch.libraries", "/tmp/driver.jar" );
    expectInvalid( "is not a jar in a Unity Catalog volume" );
    props.put( "databricks.launch.libraries", "/Volumes/main/pdi/artifacts/pdi-spark-driver.jar" );
    props.put( "databricks.launch.workers", "many" );
    expectInvalid( "databricks.launch.workers must be a whole number" );
    props.put( "databricks.launch.workers", "501" );
    expectInvalid( "databricks.launch.workers must be between 0 and 500" );
    props.remove( "databricks.launch.workers" );
    assertEquals( 1, DatabricksLaunchSettings.from( props ).getWorkers() );
    assertEquals( null, DatabricksLaunchSettings.from( props ).getStaging() );
  }

  @Test
  public void stagingSettingsGoTogetherAndMakeLibrariesOptional() {
    props.put( "databricks.launch.stage.volume", "/Volumes/main/pdi/artifacts" );
    expectInvalid( "databricks.launch.stage.bundle is required" );
    props.put( "databricks.launch.stage.bundle", "/opt/pdi/pdi-spark-driver.zip" );
    expectInvalid( "databricks.launch.stage.driverJar is required" );
    props.put( "databricks.launch.stage.driverJar", "/opt/pdi/pdi-spark-driver.jar" );
    props.remove( "databricks.launch.libraries" );
    DatabricksLaunchSettings settings = DatabricksLaunchSettings.from( props );
    assertEquals( List.of(), settings.getLibraries() );
    assertEquals( "/Volumes/main/pdi/artifacts", settings.getStaging().getVolume() );
    assertEquals( 50, settings.getStaging().getPartMegabytes() );
    assertEquals( 7, settings.getStaging().getKeepDays() );
    props.put( "databricks.launch.stage.volume", "dbfs:/pdi" );
    expectInvalid( "is not a Unity Catalog volume folder" );
    props.put( "databricks.launch.stage.volume", "/Volumes/main/pdi/artifacts" );
    props.put( "databricks.launch.stage.partMegabytes", "0" );
    expectInvalid( "databricks.launch.stage.partMegabytes must be between 1 and 5120" );
  }

  private void expectInvalid( String message ) {
    try {
      DatabricksLaunchSettings.from( props );
      fail( "expected: " + message );
    } catch ( IllegalArgumentException e ) {
      assertTrue( e.getMessage(), e.getMessage().contains( message ) );
    }
  }
}
