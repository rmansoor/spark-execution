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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

/**
 * The staged bundle for the runs of this daemon (CWDI-293): staged on the first run, then kept while the local bundle
 * and driver jar are unchanged (same size and modification time), so a run doesn't hash 600 MB again. After each new
 * staging, bundle folders older than the keep time are removed; a failure there is logged and doesn't stop the run.
 */
public class StagedBundles implements DatabricksLaunchStrategy.BundleSource {
  private static final Logger LOG = LoggerFactory.getLogger( StagedBundles.class );

  private final ArtifactStager stager;
  private final Path bundle;
  private final Path driverJar;
  private final Duration keep;
  private ArtifactStager.StagedBundle staged;
  private String stamp;

  public StagedBundles( ArtifactStager stager, Path bundle, Path driverJar, Duration keep ) {
    this.stager = stager;
    this.bundle = bundle;
    this.driverJar = driverJar;
    this.keep = keep;
  }

  @Override public synchronized ArtifactStager.StagedBundle get() throws IOException {
    String now = stamp( bundle ) + "|" + stamp( driverJar );
    if ( staged != null && now.equals( stamp ) ) {
      return staged;
    }
    ArtifactStager.StagedBundle fresh = stager.stage( bundle, driverJar );
    staged = fresh;
    stamp = now;
    try {
      List<String> removed = stager.removeStale( fresh.getKey(), keep );
      if ( !removed.isEmpty() ) {
        LOG.info( "Removed {} Databricks bundle folder(s) older than {} days: {}", removed.size(), keep.toDays(),
          removed );
      }
    } catch ( IOException | RuntimeException e ) {
      LOG.warn( "Old Databricks bundle folders were not removed: {}", e.getMessage() );
    }
    return fresh;
  }

  private static String stamp( Path file ) throws IOException {
    if ( !Files.isRegularFile( file ) ) {
      throw new IOException( "The PDI bundle file " + file + " is missing (databricks.launch.stage.*)" );
    }
    return Files.size( file ) + "@" + Files.getLastModifiedTime( file ).toMillis();
  }
}
