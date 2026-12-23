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

package com.pentaho.di.engine.spark.util;

import com.pentaho.di.engine.spark.capabilities.StepCapabilityRegistry;

import java.util.List;

/**
 * Answers step questions for the engine and the Spoon canvas. The data lives in
 * {@link StepCapabilityRegistry}, which the readiness plugin reads too.
 */
public class SparkStepsCategory {

  private SparkStepsCategory() { }

  /**
   * Steps that have Spark Native Operations available. These steps work independently and are supported by Spark.
   */
  public static final List<String> SPARK_AWARE_STEPS = StepCapabilityRegistry.getInstance().getNativeSteps();

  /**
   * Checks if the given step is safe to run in parallel in Spark. A step is parallel safe when all its
   * capabilities are {@code ROW_LOCAL} or {@code KEYED}. Steps with no registry entry are {@code ROW_LOCAL}.
   *
   * @param stepId the step id to check, case-insensitive
   * @return {@code true} if the step does not require forced coalescing
   */
  public static boolean isParallelSafe( String stepId ) {
    return StepCapabilityRegistry.getInstance().isParallelSafe( stepId );
  }

  /**
   * Checks if the given step is supported by Spark native operations.
   *
   * @param stepId the step id to check, case-insensitive
   * @return {@code true} if the step is Spark aware, {@code false} otherwise
   */
  public static boolean isSparkAware( String stepId ) {
    return StepCapabilityRegistry.getInstance().isNative( stepId );
  }
}
