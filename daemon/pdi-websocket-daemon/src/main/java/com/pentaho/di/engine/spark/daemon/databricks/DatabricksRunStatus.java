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

import java.util.Objects;

/**
 * A run's state as the Jobs API reports it: {@code state.life_cycle_state}, {@code state.result_state} (set once the
 * run has ended) and {@code state.state_message}. Values are kept as strings, the API's names, so a value a newer API
 * adds does not break reading the run (see {@link DatabricksAppHandle#map}).
 */
public final class DatabricksRunStatus {
  private final String lifeCycleState;
  private final String resultState;
  private final String stateMessage;

  public DatabricksRunStatus( String lifeCycleState, String resultState, String stateMessage ) {
    this.lifeCycleState = Objects.requireNonNull( lifeCycleState, "lifeCycleState" );
    this.resultState = resultState;
    this.stateMessage = stateMessage == null ? "" : stateMessage;
  }

  public String getLifeCycleState() {
    return lifeCycleState;
  }

  /** Null while the run has not ended. */
  public String getResultState() {
    return resultState;
  }

  public String getStateMessage() {
    return stateMessage;
  }

  @Override public String toString() {
    return lifeCycleState + ( resultState == null ? "" : "/" + resultState )
      + ( stateMessage.isEmpty() ? "" : ": " + stateMessage );
  }
}
