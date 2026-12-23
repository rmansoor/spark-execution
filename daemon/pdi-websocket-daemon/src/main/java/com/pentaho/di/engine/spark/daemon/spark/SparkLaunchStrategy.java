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

package com.pentaho.di.engine.spark.daemon.spark;

import org.apache.spark.launcher.SparkAppHandle;
import org.pentaho.di.engine.api.remote.ExecutionRequest;

import java.io.IOException;

/**
 * Starts the Spark application for an execution request and returns a handle to track it.
 * <p>
 * {@link SparkLauncherStrategy} uses {@code SparkLauncher} (local, standalone, YARN, Kubernetes).
 * Other targets, such as Databricks, implement this interface and return their own {@link SparkAppHandle}.
 * </p>
 */
public interface SparkLaunchStrategy {

  /**
   * Launches the Spark application for the request.
   *
   * @param executionRequest the request containing transformation details and parameters
   * @return a handle that reports the application's state and can kill it
   * @throws IOException if the application cannot be set up or launched
   */
  SparkAppHandle launch( ExecutionRequest executionRequest ) throws IOException;
}
