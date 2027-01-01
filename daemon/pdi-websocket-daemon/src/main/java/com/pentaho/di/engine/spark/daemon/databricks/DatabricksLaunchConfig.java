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

import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import com.pentaho.di.engine.spark.daemon.spark.ExecutionRequestUtil;
import com.pentaho.di.engine.spark.daemon.spark.SparkLaunchStrategy;
import com.pentaho.di.engine.spark.daemon.spark.SparkLauncherStrategy;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.core.env.Environment;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.concurrent.Executors;

/**
 * Picks the launch strategy: Databricks when {@code spark.master=databricks}, else SparkLauncher (local, standalone,
 * YARN, Kubernetes) as before. Daemon-wide for now; per run configuration with CWDI-295.
 */
@Configuration
public class DatabricksLaunchConfig {
  /** The spark.master value that selects Databricks. */
  public static final String DATABRICKS_MASTER = "databricks";
  static final long POLL_SECONDS = 10;
  static final int MAX_POLL_FAILURES = 6;

  @Bean
  @Primary
  public SparkLaunchStrategy sparkLaunchStrategy( ApplicationProperties config, SparkLauncherStrategy sparkLauncher,
                                                  DatabricksProfileRegistry profiles, ExecutionRequestUtil util,
                                                  Environment environment ) {
    if ( !DATABRICKS_MASTER.equalsIgnoreCase( config.getSparkMaster() ) ) {
      return sparkLauncher;
    }
    DatabricksLaunchSettings settings = DatabricksLaunchSettings.from( environment::getProperty );
    DatabricksProfile profile = profiles.require( settings.getProfile() );
    HttpClient http = HttpClient.newBuilder().connectTimeout( Duration.ofSeconds( 20 ) ).build();
    DatabricksAuth auth = DatabricksAuth.forProfile( profile, http );
    DatabricksRuns runs = new RestDatabricksRuns( profile.getHost(), auth, http );
    DatabricksLaunchSettings.Staging staging = settings.getStaging();
    StagedBundles bundles = staging == null ? null : new StagedBundles(
      new ArtifactStager( profile.getHost(), auth, http, staging.getVolume(), staging.getPartMegabytes() * 1024L * 1024L ),
      staging.getBundle(), staging.getDriverJar(), Duration.ofDays( staging.getKeepDays() ) );
    return new DatabricksLaunchStrategy( config, settings, runs, util,
      Executors.newSingleThreadScheduledExecutor( r -> {
        Thread t = new Thread( r, "databricks-run-poller" );
        t.setDaemon( true );
        return t;
      } ), POLL_SECONDS, MAX_POLL_FAILURES, bundles );
  }
}
