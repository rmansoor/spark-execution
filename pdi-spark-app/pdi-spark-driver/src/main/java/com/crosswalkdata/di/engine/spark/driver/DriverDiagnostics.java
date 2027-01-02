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

import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerApplicationEnd;

import java.io.PrintStream;
import java.util.Map;
import java.util.function.Supplier;

/**
 * What ends a driver run (S2: on Databricks the run failed with "Spark became unavailable" after the transformation
 * had finished). Prints a dump of every thread to stderr when the Spark application ends and when the JVM shuts
 * down. A thread that stopped the Spark context is still in {@code SparkContext.stop} in the first dump; a thread
 * that called {@code System.exit} waits in {@code Shutdown.exit} in the second.
 */
public final class DriverDiagnostics {
  static final int FRAMES = 30;

  private DriverDiagnostics() {
  }

  /** Every live thread with its state and up to {@value #FRAMES} frames. */
  static String threadDump() {
    StringBuilder out = new StringBuilder();
    for ( Map.Entry<Thread, StackTraceElement[]> e : Thread.getAllStackTraces().entrySet() ) {
      Thread t = e.getKey();
      out.append( '"' ).append( t.getName() ).append( "\" " ).append( t.isDaemon() ? "daemon " : "" )
        .append( t.getState() ).append( '\n' );
      StackTraceElement[] frames = e.getValue();
      for ( int i = 0; i < Math.min( FRAMES, frames.length ); i++ ) {
        out.append( "    at " ).append( frames[ i ] ).append( '\n' );
      }
    }
    return out.toString();
  }

  /** A listener that dumps the threads when the Spark application ends. */
  static SparkListener applicationEndListener( PrintStream out, Supplier<String> dump ) {
    return new SparkListener() {
      @Override public void onApplicationEnd( SparkListenerApplicationEnd end ) {
        out.println( "PDI driver: the Spark application ended (" + end.time() + "); threads:\n" + dump.get() );
      }
    };
  }

  /** Installs both dumps: on the running Spark context when there is one, and at JVM shutdown. */
  static void install() {
    scala.Option<org.apache.spark.sql.SparkSession> session = org.apache.spark.sql.SparkSession.getDefaultSession();
    if ( session.isDefined() ) {
      session.get().sparkContext()
        .addSparkListener( applicationEndListener( System.err, DriverDiagnostics::threadDump ) );
    }
    Runtime.getRuntime().addShutdownHook( new Thread(
      () -> System.err.println( "PDI driver: the JVM is shutting down; threads:\n" + threadDump() ),
      "pdi-driver-shutdown-dump" ) );
  }
}
