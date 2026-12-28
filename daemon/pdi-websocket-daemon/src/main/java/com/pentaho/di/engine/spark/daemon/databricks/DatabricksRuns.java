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

import java.io.IOException;

/**
 * The two Jobs API calls a submitted run needs after {@code runs/submit}: read its state and cancel it. A seam over the
 * Databricks SDK, so {@link DatabricksAppHandle} can be tested without a workspace.
 */
public interface DatabricksRuns {

  /** {@code POST /api/2.2/jobs/runs/submit}: starts a one-time run and returns its run ID. */
  long submit( com.fasterxml.jackson.databind.JsonNode request ) throws IOException;

  /** {@code GET /api/2.2/jobs/runs/get}: the run's state. */
  DatabricksRunStatus status( long runId ) throws IOException;

  /** {@code POST /api/2.2/jobs/runs/cancel}. Cancelling a run that has already ended is not an error. */
  void cancel( long runId ) throws IOException;
}
