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

package com.crosswalkdata.di.engine.spark.driver;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Copies the driver's log files to a folder (a Unity Catalog volume on Databricks) every {@code period} seconds and
 * once more at the end, so the logs of a run that is killed (its time limit) can still be read. Databricks' own log
 * delivery (cluster_log_conf) did not deliver in S1/S2. Copies are whole-file overwrites: a volume takes sequential
 * writes of a new file, not appends. A failed copy is skipped and tried again at the next tick.
 */
public final class DriverLogCopier implements AutoCloseable {
  /** The environment variable naming the destination folder; unset = no copying. */
  static final String ENV = "PDI_DRIVER_LOG_VOLUME";
  /** The driver's log folder on a Databricks node. */
  static final Path DATABRICKS_LOGS = Path.of( "/databricks/driver/logs" );
  static final List<String> FILES = List.of( "log4j-active.log", "stdout", "stderr" );

  private final Path source;
  private final Path destination;
  private final ScheduledExecutorService scheduler;
  private volatile boolean failureReported;

  DriverLogCopier( Path source, Path destination, long periodSeconds ) {
    this.source = source;
    this.destination = destination;
    this.scheduler = Executors.newSingleThreadScheduledExecutor( r -> {
      Thread t = new Thread( r, "pdi-driver-log-copier" );
      t.setDaemon( true );
      return t;
    } );
    scheduler.scheduleWithFixedDelay( this::copyNow, periodSeconds, periodSeconds, TimeUnit.SECONDS );
  }

  /** Starts copying when {@value #ENV} is set; registers a last copy at JVM shutdown. @return null when not set */
  static DriverLogCopier startIfConfigured( String destination ) {
    if ( destination == null || destination.isBlank() ) {
      return null;
    }
    DriverLogCopier copier = new DriverLogCopier( DATABRICKS_LOGS, Path.of( destination.trim() ), 30 );
    System.err.println( "PDI driver: copying " + DATABRICKS_LOGS + " to " + destination.trim() + " every 30 s" );
    Runtime.getRuntime().addShutdownHook( new Thread( copier::close, "pdi-driver-log-copier-last" ) );
    return copier;
  }

  /** Copies each log file that exists; @return how many were copied */
  int copyNow() {
    int copied = 0;
    try {
      Files.createDirectories( destination );
    } catch ( IOException e ) {
      reportOnce( e );
      return 0;
    }
    for ( String name : FILES ) {
      Path from = source.resolve( name );
      if ( Files.isRegularFile( from ) ) {
        try {
          Files.copy( from, destination.resolve( name ), StandardCopyOption.REPLACE_EXISTING );
          copied++;
        } catch ( IOException e ) {
          reportOnce( e );   // tried again at the next tick
        }
      }
    }
    return copied;
  }

  /** The first failure goes to stderr (in the run's output), so a copy that never works can be diagnosed. */
  private void reportOnce( IOException e ) {
    if ( !failureReported ) {
      failureReported = true;
      System.err.println( "PDI driver: copying the logs from " + source + " to " + destination + " failed: " + e );
    }
  }

  @Override public void close() {
    scheduler.shutdownNow();
    copyNow();
  }
}
