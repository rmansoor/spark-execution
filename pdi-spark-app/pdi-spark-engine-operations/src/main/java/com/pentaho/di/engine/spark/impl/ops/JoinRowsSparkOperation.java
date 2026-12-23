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
import com.pentaho.di.engine.spark.annotations.JoinTunable;
import com.pentaho.di.engine.spark.annotations.SparkTuningSetting;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.exception.SparkOperationException;
import com.pentaho.di.engine.spark.impl.functions.JoinRowsFilterFunction;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.engine.spark.impl.ops.util.JoinTuner;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Hop;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.joinrows.JoinRowsMeta;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;

@DatasetTunable @JoinTunable
@SparkOperationMapping( stepIds = { "JoinRows" } )
public class JoinRowsSparkOperation extends BaseSparkOperation implements JoinTuner {

  private static final Class<?> PKG = JoinRowsSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( JoinRowsSparkOperation.class );

  // Message keys
  private static final String INITIALIZING_OPERATION = "JoinRowsSparkOperation.InitializingOperation";
  private static final String JOIN_ROWS_CONFIG = "JoinRowsSparkOperation.JoinRowsConfig";
  private static final String CONDITION_EMPTY = "JoinRowsSparkOperation.ConditionEmpty";
  private static final String TEMP_DIRECTORY = "JoinRowsSparkOperation.TempDirectory";
  private static final String TEMP_FILE_PREFIX = "JoinRowsSparkOperation.TempFilePrefix";
  private static final String CACHE_SIZE = "JoinRowsSparkOperation.CacheSize";
  private static final String INITIALIZATION_COMPLETED = "JoinRowsSparkOperation.InitializationCompleted";
  private static final String APPLYING_OPERATION = "JoinRowsSparkOperation.ApplyingOperation";
  private static final String FETCHING_OPERATION = "JoinRowsSparkOperation.FetchingOperation";
  private static final String OPERATION_FOUND = "JoinRowsSparkOperation.OperationFound";
  private static final String PROCESSING_HOP = "JoinRowsSparkOperation.ProcessingHop";
  private static final String LOADING_DATASET = "JoinRowsSparkOperation.LoadingDataset";
  private static final String APPLYING_JOIN_TUNING = "JoinRowsSparkOperation.ApplyingJoinTuning";
  private static final String LOADED_DATASETS = "JoinRowsSparkOperation.LoadedDatasets";
  private static final String INPUT_OPERATIONS_ORDER = "JoinRowsSparkOperation.InputOperationsOrder";
  private static final String PERFORMING_CROSS_JOIN = "JoinRowsSparkOperation.PerformingCrossJoin";
  private static final String STARTING_WITH_FIRST = "JoinRowsSparkOperation.StartingWithFirst";
  private static final String EXECUTING_CROSS_JOIN = "JoinRowsSparkOperation.ExecutingCrossJoin";
  private static final String CROSS_JOIN_COMPLETED = "JoinRowsSparkOperation.CrossJoinCompleted";
  private static final String RESULT_SCHEMA_FIELDS = "JoinRowsSparkOperation.ResultSchemaFields";
  private static final String CONDITION_NOT_EMPTY = "JoinRowsSparkOperation.ConditionNotEmpty";
  private static final String CONDITION_DETAILS = "JoinRowsSparkOperation.ConditionDetails";
  private static final String FILTER_APPLIED = "JoinRowsSparkOperation.FilterApplied";
  private static final String NO_CONDITION = "JoinRowsSparkOperation.NoCondition";
  private static final String OPERATION_COMPLETED = "JoinRowsSparkOperation.OperationCompleted";
  private static final String CREATING_FILTER_FUNCTION = "JoinRowsSparkOperation.CreatingFilterFunction";
  private static final String PARENT_STEP_META = "JoinRowsSparkOperation.ParentStepMeta";
  private static final String REGISTERING_FILTER = "JoinRowsSparkOperation.RegisteringFilter";
  private static final String FILTER_FUNCTION_APPLIED = "JoinRowsSparkOperation.FilterFunctionApplied";
  private static final String OPERATION_NOT_FOUND = "JoinRowsSparkOperation.OperationNotFound";
  private static final String PREVIOUS_OPERATION_NOT_FOUND = "JoinRowsSparkOperation.PreviousOperationNotFound";

  // Spark Tuning
  protected FunctionLogger operationLogger = FunctionLogger.empty();
  @SparkTuningSetting( key = "join.broadcast.stepName", type = String.class )
  protected String joinBroadcastStepName;
  private transient Transformation transformation;
  private transient JoinRowsMeta meta;

  public JoinRowsSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                 JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    this.transformation = transformation;
    this.meta = MetaHelper.getTypedStepMeta( stepMeta, JoinRowsMeta.class );

    LOG.logRowlevel( BaseMessages.getString( PKG, JOIN_ROWS_CONFIG ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, CONDITION_EMPTY, meta.getCondition().isEmpty() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, TEMP_DIRECTORY, meta.getDirectory() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, TEMP_FILE_PREFIX, meta.getPrefix() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, CACHE_SIZE, meta.getCacheSize() ) );

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( JoinRowsSparkOperation::new, JoinRowsFilterFunction::new );
  }

  @Override
  public String getJoinBroadcastStepName() {
    return this.joinBroadcastStepName;
  }

  @Override
  public void logTuningMessage( String message, Object... params ) {
    operationLogger.basic( BaseMessages.getString( this.getClass(), message, params ) );
  }

  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_OPERATION, getId() ) );
    operationLogger = Util.getOperationLogger( subscriber );

    // Fetch Operation from Transformation model to get Hop Order (Kettle Behavior)
    LOG.logRowlevel( BaseMessages.getString( PKG, FETCHING_OPERATION ) );
    Optional<Operation> firstOperation = transformation.getOperations().stream()
      .filter( o -> o.getId().equals( getId() ) ).findFirst();
    Operation operation = firstOperation
      .orElseThrow( () -> new SparkOperationException( BaseMessages.getString( PKG, OPERATION_NOT_FOUND, getId() ) ) );

    LOG.logDebug( BaseMessages.getString( PKG, OPERATION_FOUND, operation.getHopsIn().size() ) );

    Map<SparkOperation, Dataset<Row>> orderedInputs = new LinkedHashMap<>();
    int hopIndex = 0;
    for ( Hop hop : operation.getHopsIn() ) {
      hopIndex++;
      LOG.logRowlevel( BaseMessages.getString( PKG, PROCESSING_HOP, hopIndex, hop.getFrom().getId() ) );

      // Fetch the appropriate SparkOperation based on the hop ID
      Optional<SparkOperation> firstSparkOperation = subscriber.getDatasetInputs().keySet().stream()
        .filter( o -> o.getId().equals( hop.getFrom().getId() ) ).findFirst();
      SparkOperation sparkOperation = firstSparkOperation
        .orElseThrow( () -> new SparkOperationException(
          BaseMessages.getString( PKG, PREVIOUS_OPERATION_NOT_FOUND, hop.getFrom().getId() ) ) );

      LOG.logDebug( BaseMessages.getString( PKG, LOADING_DATASET, sparkOperation.getId() ) );
      Dataset<Row> inputDataset = subscriber.getDatasetInputs().get( sparkOperation );

      // apply join tuning if applicable
      LOG.logRowlevel( BaseMessages.getString( PKG, APPLYING_JOIN_TUNING, sparkOperation.getId() ) );
      inputDataset = applyJoinTuning( sparkOperation.getId(), inputDataset );

      orderedInputs.put( sparkOperation, inputDataset );
    }

    LOG.logDebug( BaseMessages.getString( PKG, LOADED_DATASETS, orderedInputs.size() ) );
    String operationIds = orderedInputs.keySet().stream()
      .map( SparkOperation::getId )
      .collect( Collectors.joining( ", " ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_OPERATIONS_ORDER, operationIds ) );

    // Join Datasets
    LOG.logDebug( BaseMessages.getString( PKG, PERFORMING_CROSS_JOIN, orderedInputs.size() ) );
    Iterator<Dataset<Row>> iterator = orderedInputs.values().iterator();
    Dataset<Row> result = iterator.next();
    LOG.logRowlevel( BaseMessages.getString( PKG, STARTING_WITH_FIRST ) );

    int joinCount = 0;
    while ( iterator.hasNext() ) {
      joinCount++;
      LOG.logRowlevel( BaseMessages.getString( PKG, EXECUTING_CROSS_JOIN, joinCount ) );
      result = result.crossJoin( iterator.next() );
    }

    LOG.logDebug( BaseMessages.getString( PKG, CROSS_JOIN_COMPLETED, joinCount ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, RESULT_SCHEMA_FIELDS, result.schema().fields().length ) );

    // Filter Results
    // Yes it would be more efficient to pre filter; but Kettle does not do this; hopefully Catalyst will optimize
    // this under the covers.
    if ( !meta.getCondition().isEmpty() ) {
      LOG.logDebug( BaseMessages.getString( PKG, CONDITION_NOT_EMPTY ) );
      LOG.logRowlevel( BaseMessages.getString( PKG, CONDITION_DETAILS, meta.getCondition().toString() ) );

      Dataset<Row> filteredResult = doFilter( result, subscriber );
      LOG.logDebug( BaseMessages.getString( PKG, FILTER_APPLIED ) );

      subscriber.setDatasetOutput( filteredResult );
    } else {
      LOG.logDebug( BaseMessages.getString( PKG, NO_CONDITION ) );
      subscriber.setDatasetOutput( result );
    }

    LOG.logDebug( BaseMessages.getString( PKG, OPERATION_COMPLETED, getId() ) );
  }

  private Dataset<Row> doFilter( Dataset<Row> ds, Subscriber subscriber ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_FILTER_FUNCTION ) );

    StepMeta parentMeta = meta.getParentStepMeta();
    LOG.logRowlevel( BaseMessages.getString( PKG, PARENT_STEP_META, parentMeta.getName() ) );

    JoinRowsFilterFunction filterFunction = new JoinRowsFilterFunction(
      operationUUID,
      parentMeta,
      subscriber.getMetricsAccumulator() );

    LOG.logRowlevel( BaseMessages.getString( PKG, REGISTERING_FILTER, parentMeta.getStepID() ) );

    Dataset<Row> filtered = ds.filter( filterFunction.asFilterFunction( parentMeta.getStepID() ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, FILTER_FUNCTION_APPLIED ) );

    return filtered;
  }

}
