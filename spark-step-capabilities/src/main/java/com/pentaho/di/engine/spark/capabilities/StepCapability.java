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

package com.pentaho.di.engine.spark.capabilities;

/**
 * What a step needs from the engine when it runs on Spark.
 */
public enum StepCapability {
  /** Each row is processed on its own. Safe to run on any number of partitions. */
  ROW_LOCAL( true ),
  /** Needs all rows with the same key in one partition. Safe once the data is repartitioned by key. */
  KEYED( true ),
  /** Depends on global row order or on seeing every row (sequences, last-row detection, blocking). */
  GLOBAL_ORDER( false ),
  /** Produces rows from an external source and has no input hop. */
  INPUT( false ),
  /** Writes to an external system or has other effects outside the row stream. */
  SIDE_EFFECT( false );

  private final boolean parallelSafe;

  StepCapability( boolean parallelSafe ) {
    this.parallelSafe = parallelSafe;
  }

  /** @return true if a step with only this capability can run on many partitions without forced coalescing */
  public boolean isParallelSafe() {
    return parallelSafe;
  }
}
