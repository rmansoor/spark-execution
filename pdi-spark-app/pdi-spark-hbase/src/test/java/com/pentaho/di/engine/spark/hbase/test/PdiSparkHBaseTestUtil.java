package com.pentaho.di.engine.spark.hbase.test;
/*
 * ! HITACHI VANTARA PROPRIETARY AND CONFIDENTIAL
 *
 *  Copyright 2025 Hitachi Vantara. All rights reserved.
 *
 *  NOTICE: All information including source code contained herein is, and
 *  remains the sole property of Hitachi Vantara and its licensors. The intellectual
 *  and technical concepts contained herein are proprietary and confidential
 *  to, and are trade secrets of Hitachi Vantara and may be covered by U.S. and foreign
 *  patents, or patents in process, and are protected by trade secret and
 *  copyright laws. The receipt or possession of this source code and/or related
 *  information does not convey or imply any rights to reproduce, disclose or
 *  distribute its contents, or to manufacture, use, or sell anything that it
 *  may describe, in whole or in part. Any reproduction, modification, distribution,
 *  or public display of this information without the express written authorization
 *  from Hitachi Vantara is strictly prohibited and in violation of applicable laws and
 *  international treaties. Access to the source code contained herein is strictly
 *  prohibited to anyone except those individuals and entities who have executed
 *  confidentiality and non-disclosure agreements or other agreements with Hitachi Vantara,
 *  explicitly covering such access.
 *
 */

import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;

import java.io.IOException;

/**
 * Utility class for PdiSparkEngineOps tests
 */
public class PdiSparkHBaseTestUtil {

  /**
   * Configures a SparkSession.Builder with default settings for testing
   *
   * @param builder SparkSession.Builder to configure
   * @return configured SparkSession.Builder from the input builder
   */
  public static SparkSession.Builder configureWithDefaults( SparkSession.Builder builder ) {
    return builder
      .master( "local" ) // run locally with one thread
      .config( "spark.ui.enabled", "false" ) // headless execution
      .config( "spark.network.timeout", "15s" ) // all timeouts 15s, don't wait forever
      .config( "spark.network.timeoutInterval", "15s" )  // all timeouts 15s, don't wait forever
      .config( "spark.driver.port", "10001" ) // set fixed ports to avoid conflicts and easier debugging log files
      .config( "spark.blockManager.port", "10002" ) // set fixed ports to avoid conflicts and easier debugging log files
      .config( "spark.driver.host", "localhost" ); // using localhost instead of ip to avoid network issues
  }

  /**
   * Closes the given SparkSession and JavaSparkContext, collecting any IOExceptions thrown and re-throwing them as a
   * single IOException with suppressed exceptions.
   *
   * @param sparkSession      SparkSession to close, may be null
   * @param javaSparkContext  JavaSparkContext to close, may be null
   * @throws IOException if closing either resource fails
   */
  public static void close( SparkSession sparkSession, JavaSparkContext javaSparkContext ) throws IOException {
    IOException exception = null;
    if ( sparkSession != null ) {
      try {
        sparkSession.close();
      } catch ( Exception e ) {
        exception = new IOException( "Failed to close SparkSession", e );
      }
    }
    if ( javaSparkContext != null && !javaSparkContext.sc().isStopped() ) {
      try {
        javaSparkContext.close();
      } catch ( Exception e ) {
        if ( exception == null ) {
          exception = new IOException( "Failed to close JavaSparkContext", e );
        } else {
          exception.addSuppressed( e );
        }
      }
    }
    if ( exception != null ) {
      throw exception;
    }
  }
}
