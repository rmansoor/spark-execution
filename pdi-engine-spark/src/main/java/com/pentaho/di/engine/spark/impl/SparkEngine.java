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

package com.pentaho.di.engine.spark.impl;

import com.pentaho.di.engine.spark.api.SparkOperationResolver;
import org.pentaho.di.core.annotations.EnginePlugin;
import org.pentaho.di.engine.api.Engine;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.ExecutionResult;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.api.reporting.Metrics;

import java.util.Map;
import java.util.concurrent.ExecutorService;

public class SparkEngine implements Engine {
  private final ExecutorService executorService;
  private final SparkOperationResolver resolver;

  public SparkEngine( ExecutorService executorService, SparkOperationResolver operationResolver ) {
    this.executorService = executorService;
    resolver = operationResolver;
  }

  public ExecutorService getExecutorService() {
    return executorService;
  }

  @Override public ExecutionContext prepare( Transformation trans ) {
    return new SparkEngineContext( this, trans, resolver );
  }

  @Override public String getId() {
    return SparkEngine.class.getAnnotation( EnginePlugin.class ).id();
  }

  /**
   * Stops the engine's executor. The Spark context stays running: the engine takes the one it finds and does not own
   * it. On Databricks it is the runtime's, and stopping it fails the job ("Spark became unavailable"). Whoever
   * created the session stops it ({@code SparkContextDriver} does, when it created it).
   */
  @Override public void shutdown() {
    if ( executorService != null ) {
      executorService.shutdown();
    }
  }

  static class Result implements ExecutionResult {
    private static final long serialVersionUID = 6008932223982487127L;

    private final Map<Operation, Metrics> report;

    Result( Map<Operation, Metrics> report ) {
      this.report = report;
    }

    @Override public Map<Operation, Metrics> getDataEventReport() {
      return report;
    }
  }

}
