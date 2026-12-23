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

package com.pentaho.di.engine.spark.impl.ops;

import com.pentaho.di.engine.spark.annotations.DatasetTunable;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.CustomCollectionAccumulator;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.engine.spark.spi.KettleStepFunction;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.util.AccumulatorV2;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * Generic wrapper for steps that may be parallelized
 * <p>
 * Created by hudak on 3/6/17.
 */
@DatasetTunable
public class GenericSparkOperation extends BaseSparkOperation {
  private static final Class<?> PKG = GenericSparkOperation.class;

  // Message keys
  private static final String INITIALIZING_OPERATION = "GenericSparkOperation.InitializingOperation";
  private static final String OPERATION_UUID = "GenericSparkOperation.OperationUUID";
  private static final String STEP_ID = "GenericSparkOperation.StepID";
  private static final String PARALLEL_SAFE = "GenericSparkOperation.ParallelSafe";
  private static final String STEP_TYPE = "GenericSparkOperation.StepType";
  private static final String WRAPPER_CREATED = "GenericSparkOperation.WrapperCreated";
  private static final String STARTING_APPLY = "GenericSparkOperation.StartingApply";
  private static final String CREATED_STRUCT_TYPE = "GenericSparkOperation.CreatedStructType";
  private static final String INPUT_DATASET_AVAILABLE = "GenericSparkOperation.InputDatasetAvailable";
  private static final String COALESCING_DECISION = "GenericSparkOperation.CoalescingDecision";
  private static final String APPLIED_COALESCE = "GenericSparkOperation.AppliedCoalesce";
  private static final String RETRIEVED_ACCUMULATORS = "GenericSparkOperation.RetrievedAccumulators";
  private static final String SET_METRICS_ACCUMULATOR = "GenericSparkOperation.SetMetricsAccumulator";
  private static final String REGISTERING_ACCUMULATORS = "GenericSparkOperation.RegisteringAccumulators";
  private static final String TRANS_LOGGER_SET = "GenericSparkOperation.TransLoggerSet";
  private static final String OP_LOGGER_SET = "GenericSparkOperation.OpLoggerSet";
  private static final String PROCESSING_DATASET = "GenericSparkOperation.ProcessingDataset";
  private static final String NO_INPUT_DATASET = "GenericSparkOperation.NoInputDataset";
  private static final String SET_COUNT_ROW_IN = "GenericSparkOperation.SetCountRowIn";
  private static final String ERROR_DRIVER_EXECUTION = "GenericSparkOperation.ErrorDriverExecution";
  private static final String CREATING_DATASET_FROM_DRIVER = "GenericSparkOperation.CreatingDatasetFromDriver";
  private static final String SET_DATASET_OUTPUT = "GenericSparkOperation.SetDatasetOutput";
  private static final String RETURNING_LOGICAL_OPERATION = "GenericSparkOperation.ReturningLogicalOperation";
  private static final String RETURNING_PARALLEL_SAFE = "GenericSparkOperation.ReturningParallelSafe";
  private static final String FORCE_COALESCE_OVERRIDE = "GenericSparkOperation.ForceCoalesceOverride";
  private static final String LOG_FORCING_COALESCE_ON_STEP = "GenericSparkOperation.ForcingCoalesceOnStep";

  private static final String PROPERTY_STEP_TUNING_OVERRIDE_FORCE_COALESCE_LIST =
    "STEP_TUNING_OVERRIDE_FORCE_COALESCE_LIST";
  private final transient JavaSparkContext sparkContext;
  private final boolean parallelSafe;
  private final transient StepMeta stepMeta;
  private KettleStepFunction wrapper;
  // Logging
  private static final LogChannelInterface LOG = new LogChannel( GenericSparkOperation.class );

  public GenericSparkOperation( JavaSparkContext sparkContext, Operation operation, StepMeta stepMeta,
                                boolean parallelSafe ) {
    super( operation );
    this.sparkContext = sparkContext;
    this.parallelSafe = parallelSafe;
    this.stepMeta = stepMeta;
    wrapper = new KettleStepFunction( this.operationUUID, stepMeta );

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OPERATION_UUID, getUUID() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, STEP_ID, stepMeta.getStepID() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, PARALLEL_SAFE, parallelSafe ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, STEP_TYPE, stepMeta.getStepMetaInterface().getClass().getSimpleName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, WRAPPER_CREATED, this.operationUUID ) );
  }

  @Override public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_APPLY, getId() ) );

    RowMetaInterface rowMeta = MetaHelper.getRowMeta( stepMeta.getParentTransMeta(), operation.getId() );
    StructType structType = new StructTypeMapper( rowMeta ).schema();
    LOG.logRowlevel( BaseMessages.getString( PKG, CREATED_STRUCT_TYPE, structType.fields().length ) );

    Optional<Dataset<Row>> input = subscriber.getDatasetInput();
    LOG.logDebug( BaseMessages.getString( PKG, INPUT_DATASET_AVAILABLE, input.isPresent() ) );

    // If not parallel safe (i.e., step in forceCoalesceList), reduce to one worker (do a input.coalesce(1)).
    // Step-level tuning can override this, if entry on application.properties is configured to allow this override
    boolean shouldCoalesce = !parallelSafe && ( !canOverrideForceCoalesceWithTuning() || !Optional.ofNullable( numPartitions ).isPresent() );
    LOG.logRowlevel( BaseMessages.getString( PKG, COALESCING_DECISION, parallelSafe,
                     canOverrideForceCoalesceWithTuning(),
                     Optional.ofNullable( numPartitions ).isPresent(),
                     shouldCoalesce ) );

    if ( shouldCoalesce ) {
      input = input.map( ds -> ds.coalesce( 1 ) );
      LOG.logDebug( BaseMessages.getString( PKG, APPLIED_COALESCE ) );
      Util.getOperationLogger( subscriber )
        .basic( BaseMessages.getString( PKG, LOG_FORCING_COALESCE_ON_STEP ) );
    }

    Map<String, AccumulatorV2> accumulators = subscriber.getAccumulators();
    LOG.logDebug( BaseMessages.getString( PKG, RETRIEVED_ACCUMULATORS, accumulators.size() ) );

    MetricsAccumulator metricsAccumulator = subscriber.getMetricsAccumulator();
    // Set Metrics Accumulator so we can have metrics
    wrapper.setMetricsAccumulator( metricsAccumulator );
    LOG.logRowlevel( BaseMessages.getString( PKG, SET_METRICS_ACCUMULATOR ) );

    long unregisteredCount = accumulators.values().stream().filter( acc -> !acc.isRegistered() ).count();
    LOG.logRowlevel( BaseMessages.getString( PKG, REGISTERING_ACCUMULATORS, unregisteredCount ) );
    accumulators.values().stream().filter( acc -> !acc.isRegistered() ).forEach( sparkContext.sc()::register );

    // Add the Logging Accumulators
    // Should be present
    boolean transLoggerSet = Optional.ofNullable( accumulators.get( SparkEngineContext.TRANS_LOGGING_ACCUM ) )
      .map( CustomCollectionAccumulator.class::cast )
      .map( FunctionLogger::new )
      .map( functionLogger -> {
        wrapper.setTransLogger( (FunctionLogger) functionLogger );
        return true;
      } ).orElse( false );
    LOG.logRowlevel( BaseMessages.getString( PKG, TRANS_LOGGER_SET, transLoggerSet ) );

    // May be present
    boolean opLoggerSet = Optional.ofNullable( accumulators.get( SparkEngineContext.OP_LOGGING_ACCUM ) )
      .map( CustomCollectionAccumulator.class::cast )
      .map( FunctionLogger::new )
      .map( functionLogger -> {
        wrapper.setOperationLogger( (FunctionLogger) functionLogger );
        return true;
      } ).orElse( false );
    LOG.logRowlevel( BaseMessages.getString( PKG, OP_LOGGER_SET, opLoggerSet ) );

    CompletableFuture<Dataset<Row>> output = input
      // Apply flatMap
      .map( ds -> {
        LOG.logDebug( BaseMessages.getString( PKG, PROCESSING_DATASET ) );
        return CompletableFuture.completedFuture( ds.mapPartitions( wrapper, Encoders.row( structType ) ) );
      } )
      // Run on driver if no input
      .orElseGet( () -> {
        LOG.logDebug( BaseMessages.getString( PKG, NO_INPUT_DATASET ) );
        metricsAccumulator.setCountRowIn( false );
        LOG.logRowlevel( BaseMessages.getString( PKG, SET_COUNT_ROW_IN ) );

        CompletableFuture<List<Row>> rows =
          CompletableFuture.supplyAsync( wrapper::runOnDriver, subscriber::registerDriverAction );
        rows.exceptionally( th -> {
          LOG.logError( BaseMessages.getString( PKG, ERROR_DRIVER_EXECUTION, th.getMessage() ), th );
          OperationErrorEvent.sendEvent( sparkContext, getUUID(), th );
          return null;
        } );
        return rows.thenApply( list -> {
          LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_DATASET_FROM_DRIVER, (list != null ? list.size() : 0) ) );
          return spark().createDataset( list, Encoders.row( structType ) );
        } );
      } );

    // broadcast result everywhere, engine will handle caching
    subscriber.setDatasetOutput( output );
    LOG.logDebug( BaseMessages.getString( PKG, SET_DATASET_OUTPUT, getId() ) );
  }

  @Override public Optional<Operation> getLogicalOperation() {
    LOG.logRowlevel( BaseMessages.getString( PKG, RETURNING_LOGICAL_OPERATION, operation.getId() ) );
    return Optional.of( operation );
  }

  public boolean isParallelSafe() {
    LOG.logRowlevel( BaseMessages.getString( PKG, RETURNING_PARALLEL_SAFE, parallelSafe, stepMeta.getName() ) );
    return parallelSafe;
  }

  protected boolean canOverrideForceCoalesceWithTuning() {
    boolean canOverride = Boolean.parseBoolean( sparkContext.getConf().getenv( PROPERTY_STEP_TUNING_OVERRIDE_FORCE_COALESCE_LIST ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, FORCE_COALESCE_OVERRIDE, canOverride, PROPERTY_STEP_TUNING_OVERRIDE_FORCE_COALESCE_LIST ) );
    return canOverride;
  }


}

