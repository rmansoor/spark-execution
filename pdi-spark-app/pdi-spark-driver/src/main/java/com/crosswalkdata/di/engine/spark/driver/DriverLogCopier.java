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
 *
 * <p>On Databricks the copies go through Hadoop's FileSystem of the running Spark context ({@code dbfs:/Volumes/...},
 * the cluster's own Unity Catalog credentials: what Spark's Parquet write uses). The node's FUSE mount refused to
 * create the folder ("Operation not permitted", S2).
 */
public final class DriverLogCopier implements AutoCloseable {
  /** The environment variable naming the destination folder; unset = no copying. */
  static final String ENV = "PDI_DRIVER_LOG_VOLUME";
  /** The driver's log folder on a Databricks node. */
  static final Path DATABRICKS_LOGS = Path.of( "/databricks/driver/logs" );
  static final List<String> FILES = List.of( "log4j-active.log", "stdout", "stderr" );

  /** Where a copy goes: a local folder, or a Hadoop FileSystem folder. */
  interface Sink {
    void write( String name, Path file ) throws IOException;
  }

  /** A local folder (tests, local runs). */
  static Sink folder( Path dir ) {
    return ( name, file ) -> {
      Files.createDirectories( dir );
      Files.copy( file, dir.resolve( name ), StandardCopyOption.REPLACE_EXISTING );
    };
  }

  /** A folder of a Hadoop FileSystem ({@code dbfs:/Volumes/...} on Databricks). */
  static Sink hadoop( org.apache.hadoop.fs.FileSystem fs, org.apache.hadoop.fs.Path dir ) {
    return ( name, file ) -> fs.copyFromLocalFile( false, true, new org.apache.hadoop.fs.Path( file.toUri() ),
      new org.apache.hadoop.fs.Path( dir, name ) );
  }

  private final Path source;
  private final String destination;
  private final Sink sink;
  private final ScheduledExecutorService scheduler;
  private volatile boolean failureReported;

  DriverLogCopier( Path source, Path destination, long periodSeconds ) {
    this( source, destination.toString(), folder( destination ), periodSeconds );
  }

  DriverLogCopier( Path source, String destination, Sink sink, long periodSeconds ) {
    this.source = source;
    this.destination = destination;
    this.sink = sink;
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
    String target = destination.trim();
    DriverLogCopier copier = new DriverLogCopier( DATABRICKS_LOGS, target, sinkFor( target ), 30 );
    System.err.println( "PDI driver: copying " + DATABRICKS_LOGS + " to " + destination.trim() + " every 30 s" );
    Runtime.getRuntime().addShutdownHook( new Thread( copier::close, "pdi-driver-log-copier-last" ) );
    return copier;
  }

  /**
   * A {@code /Volumes/...} folder through the running Spark context's Hadoop FileSystem ({@code dbfs:}); a local
   * folder when no Spark session is running.
   */
  static Sink sinkFor( String destination ) {
    scala.Option<org.apache.spark.sql.SparkSession> session = org.apache.spark.sql.SparkSession.getDefaultSession();
    if ( destination.startsWith( "/Volumes/" ) && session.isDefined() ) {
      try {
        org.apache.hadoop.conf.Configuration conf = session.get().sparkContext().hadoopConfiguration();
        org.apache.hadoop.fs.Path dir = new org.apache.hadoop.fs.Path( "dbfs:" + destination );
        return hadoop( dir.getFileSystem( conf ), dir );
      } catch ( IOException e ) {
        System.err.println( "PDI driver: no Hadoop file system for " + destination + " (" + e + "); copying locally" );
      }
    }
    return folder( Path.of( destination ) );
  }

  /** Copies each log file that exists; @return how many were copied */
  int copyNow() {
    int copied = 0;
    for ( String name : FILES ) {
      Path from = source.resolve( name );
      if ( Files.isRegularFile( from ) ) {
        try {
          sink.write( name, from );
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
