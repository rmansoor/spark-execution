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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.pentaho.di.engine.spark.annotations.DatasetTunable;
import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.functions.KettleToSparkRowFunction;
import com.pentaho.di.engine.spark.impl.functions.SparkToKettleRowFunction;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.parameters.UnknownParamException;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.transexecutor.TransExecutorMeta;
import org.pentaho.di.trans.steps.transexecutor.TransExecutorParameters;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Spark Native Operation for TransExecutor
 * <p>
 * This operation supports running sub transformations inside AEL Spark
 * <p>
 * Created by ccaspanello on 12/26/17.
 */
@SuppressWarnings( "PackageAccessibility" )
@DatasetTunable
@SparkOperationMapping( stepIds = { "TransExecutor" } )
public class TransExecutorSparkOperation extends BaseSparkOperation {

  private static final long serialVersionUID = -4186228183586733870L;
  private static final Class<?> PKG = TransExecutorSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( TransExecutorSparkOperation.class );

  // Message keys
  private static final String INITIALIZING_OPERATION = "TransExecutorSparkOperation.InitializingOperation";
  private static final String OPERATION_UUID = "TransExecutorSparkOperation.OperationUUID";
  private static final String OUTPUT_ROWS_SOURCE_STEP = "TransExecutorSparkOperation.OutputRowsSourceStep";
  private static final String RESULT_FILES_TARGET_STEP = "TransExecutorSparkOperation.ResultFilesTargetStep";
  private static final String EXECUTORS_OUTPUT_STEP = "TransExecutorSparkOperation.ExecutorsOutputStep";
  private static final String INITIALIZATION_COMPLETED = "TransExecutorSparkOperation.InitializationCompleted";
  private static final String APPLY_WITH_SUBSCRIBER = "TransExecutorSparkOperation.ApplyWithSubscriber";
  private static final String STARTING_APPLY = "TransExecutorSparkOperation.StartingApply";
  private static final String INPUT_DATASET_CONTAINS = "TransExecutorSparkOperation.InputDatasetContains";
  private static final String CONFIGURED_OUTPUT_STEPS = "TransExecutorSparkOperation.ConfiguredOutputSteps";
  private static final String ANALYZING_OUTPUT_ROUTING = "TransExecutorSparkOperation.AnalyzingOutputRouting";
  private static final String ROUTING_TO_MAIN = "TransExecutorSparkOperation.RoutingToMain";
  private static final String ROUTING_TO_RESULT_ROWS = "TransExecutorSparkOperation.RoutingToResultRows";
  private static final String ROUTING_TO_FILES = "TransExecutorSparkOperation.RoutingToFiles";
  private static final String ROUTING_TO_NONE = "TransExecutorSparkOperation.RoutingToNone";
  private static final String ROUTE_HAS_OPERATIONS = "TransExecutorSparkOperation.RouteHasOperations";
  private static final String SUB_TRANS_EXECUTION_COMPLETED = "TransExecutorSparkOperation.SubTransExecutionCompleted";
  private static final String ASSIGNING_DATASETS = "TransExecutorSparkOperation.AssigningDatasets";
  private static final String DISTRIBUTING_OUTPUTS = "TransExecutorSparkOperation.DistributingOutputs";
  private static final String ADDING_TO_MAIN_ROUTE = "TransExecutorSparkOperation.AddingToMainRoute";
  private static final String ADDING_TO_FILES_ROUTE = "TransExecutorSparkOperation.AddingToFilesRoute";
  private static final String ADDING_TO_RESULT_ROWS_ROUTE = "TransExecutorSparkOperation.AddingToResultRowsRoute";
  private static final String ADDING_TO_NONE_ROUTE = "TransExecutorSparkOperation.AddingToNoneRoute";
  private static final String NO_SPECIFIC_ROUTING = "TransExecutorSparkOperation.NoSpecificRouting";
  private static final String APPLY_COMPLETED_SUCCESSFULLY = "TransExecutorSparkOperation.ApplyCompletedSuccessfully";
  private static final String APPLY_FAILED = "TransExecutorSparkOperation.ApplyFailed";
  private static final String STARTING_EXECUTE_SUB_TRANS = "TransExecutorSparkOperation.StartingExecuteSubTrans";
  private static final String PARENT_TRANS_META_RETRIEVED = "TransExecutorSparkOperation.ParentTransMetaRetrieved";
  private static final String USING_FILE_BASED_PATH = "TransExecutorSparkOperation.UsingFileBasedPath";
  private static final String ORIGINAL_PATH_BEFORE_SUBSTITUTION = "TransExecutorSparkOperation.OriginalPathBeforeSubstitution";
  private static final String USING_REPOSITORY_BASED_PATH = "TransExecutorSparkOperation.UsingRepositoryBasedPath";
  private static final String DIRECTORY = "TransExecutorSparkOperation.Directory";
  private static final String TRANSFORMATION_NAME = "TransExecutorSparkOperation.TransformationName";
  private static final String CREATING_SUB_TRANS_CONTEXT = "TransExecutorSparkOperation.CreatingSubTransContext";
  private static final String SUB_TRANS_CONTEXT_CREATED = "TransExecutorSparkOperation.SubTransContextCreated";
  private static final String GENERATING_PARAMETER_MAPPINGS = "TransExecutorSparkOperation.GeneratingParameterMappings";
  private static final String SETTING_PARAMETERS = "TransExecutorSparkOperation.SettingParameters";
  private static final String PARAMETER = "TransExecutorSparkOperation.Parameter";
  private static final String NO_PARAMETERS_TO_SET = "TransExecutorSparkOperation.NoParametersToSet";
  private static final String SETTING_INITIAL_DATASET = "TransExecutorSparkOperation.SettingInitialDataset";
  private static final String INITIAL_DATASET_CONTAINS = "TransExecutorSparkOperation.InitialDatasetContains";
  private static final String INITIALIZING_SUBSCRIBER_CONTEXT = "TransExecutorSparkOperation.InitializingSubscriberContext";
  private static final String SUB_TRANS_CONTEXT_INITIALIZED = "TransExecutorSparkOperation.SubTransContextInitialized";
  private static final String EXECUTING_SUB_TRANS = "TransExecutorSparkOperation.ExecutingSubTrans";
  private static final String SUB_TRANS_EXECUTION_COMPLETED_IN_MS = "TransExecutorSparkOperation.SubTransExecutionCompletedInMs";
  private static final String RETRIEVING_RESULT_DATASET = "TransExecutorSparkOperation.RetrievingResultDataset";
  private static final String RESULT_DATASET_MATERIALIZED = "TransExecutorSparkOperation.ResultDatasetMaterialized";
  private static final String GATHERING_RESULT_FILES = "TransExecutorSparkOperation.GatheringResultFiles";
  private static final String RESULT_FILES_FIELD_NAME = "TransExecutorSparkOperation.ResultFilesFieldName";
  private static final String FOUND_RESULT_FILES = "TransExecutorSparkOperation.FoundResultFiles";
  private static final String RESULT_FILE = "TransExecutorSparkOperation.ResultFile";
  private static final String RESULT_FILES_DATASET_CREATED = "TransExecutorSparkOperation.ResultFilesDatasetCreated";
  private static final String SUB_TRANS_RESULTS_PACKAGED = "TransExecutorSparkOperation.SubTransResultsPackaged";
  private static final String PERFORMANCE_BREAKDOWN = "TransExecutorSparkOperation.PerformanceBreakdown";
  private static final String ERROR_EXECUTING_SUB_TRANS = "TransExecutorSparkOperation.ErrorExecutingSubTrans";
  private static final String EXCEPTION_TYPE = "TransExecutorSparkOperation.ExceptionType";
  private static final String CAUSED_BY = "TransExecutorSparkOperation.CausedBy";
  private static final String RETURNING_EMPTY_DATASETS = "TransExecutorSparkOperation.ReturningEmptyDatasets";
  private static final String STARTING_PARAM_MAPPING = "TransExecutorSparkOperation.StartingParamMapping";
  private static final String CHILD_TRANS_HAS_PARAMETERS = "TransExecutorSparkOperation.ChildTransHasParameters";
  private static final String TRANS_EXEC_STEP_HAS_OVERRIDES = "TransExecutorSparkOperation.TransExecStepHasOverrides";
  private static final String INHERITING_ALL_VARIABLES = "TransExecutorSparkOperation.InheritingAllVariables";
  private static final String REPLACING_NULL_PARAMETER = "TransExecutorSparkOperation.ReplacingNullParameter";
  private static final String INITIAL_PARAM_MAP_CONTAINS = "TransExecutorSparkOperation.InitialParamMapContains";
  private static final String PARAM_ALREADY_SET = "TransExecutorSparkOperation.ParamAlreadySet";
  private static final String USING_DEFAULT_FROM_CHILD = "TransExecutorSparkOperation.UsingDefaultFromChild";
  private static final String INHERITING_ADDITIONAL_PARAMS = "TransExecutorSparkOperation.InheritingAdditionalParams";
  private static final String INHERITED_ADDITIONAL_PARAM = "TransExecutorSparkOperation.InheritedAdditionalParam";
  private static final String PARAM_MAPPING_COMPLETED = "TransExecutorSparkOperation.ParamMappingCompleted";
  private static final String RETRIEVED_PARAMETER_FROM_TRANS_META = "TransExecutorSparkOperation.RetrievedParameterFromTransMeta";
  private static final String UNKNOWN_PARAM_EXCEPTION = "TransExecutorSparkOperation.UnknownParamException";
  private static final String STACK_TRACE = "TransExecutorSparkOperation.StackTrace";

  private static final String UNKNOWN = "unknown";

  private final TransExecutorMeta transExecutorMeta;
  private final JavaSparkContext sparkContext;
  private final SparkEngineContext sparkEngineContext;
  private MetricsAccumulator metricsAccumulator = MetricsAccumulator.empty();

  /**
   * Default Constructor
   * <p>
   * Called by reflection in {@link SparkOperationFactory}
   */
  @SuppressWarnings( "unused" )
  @VisibleForTesting
  // Had to change from private to support Unit testing
  protected TransExecutorSparkOperation(
    Operation operation, Transformation transformation, StepMeta stepMeta, JavaSparkContext sparkContext,
    ExecutionContext executionContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OPERATION_UUID, operation.getId() ) );

    this.transExecutorMeta = MetaHelper.getTypedStepMeta( stepMeta, TransExecutorMeta.class );
    this.sparkContext = sparkContext;
    this.sparkEngineContext = (SparkEngineContext) executionContext;

    LOG.logRowlevel( BaseMessages.getString( PKG, OUTPUT_ROWS_SOURCE_STEP, transExecutorMeta.getOutputRowsSourceStep() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, RESULT_FILES_TARGET_STEP, transExecutorMeta.getResultFilesTargetStep() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, EXECUTORS_OUTPUT_STEP, transExecutorMeta.getExecutorsOutputStep() ) );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  /**
   * Factory Method invoked by Blueprint
   *
   * @return SparkOperationFactory
   */
  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( TransExecutorSparkOperation::new, SparkToKettleRowFunction::new,
      KettleToSparkRowFunction::new );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, APPLY_WITH_SUBSCRIBER, subscriber ) );
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_APPLY, getUUID() ) );
    long startTime = System.currentTimeMillis();

    try {
      metricsAccumulator = subscriber.getMetricsAccumulator();
      Dataset<Row> input = subscriber.getDatasetInput().orElse( this.emptyDataset() );
      // count() runs a Spark job over everything upstream: only when debug logging is on
      if ( LOG.isDebug() ) {
        LOG.logDebug( BaseMessages.getString( PKG, INPUT_DATASET_CONTAINS, input.count() ) );
      }

      Optional<String> outputRowsStep = Optional.ofNullable( transExecutorMeta.getOutputRowsSourceStep() );
      Optional<String> resultFilesStep = Optional.ofNullable( transExecutorMeta.getResultFilesTargetStep() );
      Optional<String> executorsOutputStep = Optional.ofNullable( transExecutorMeta.getExecutorsOutputStep() );

      LOG.logRowlevel( BaseMessages.getString( PKG, CONFIGURED_OUTPUT_STEPS, outputRowsStep.orElse( "none" ),
        resultFilesStep.orElse( "none" ), executorsOutputStep.orElse( "none" ) ) );

      // Tell subscribers which steps are coming out of the transformation
      LOG.logRowlevel( BaseMessages.getString( PKG, ANALYZING_OUTPUT_ROUTING, subscriber.getExpectedOutputs().size() ) );
      Map<Route, List<SparkOperation>> outputGroups = subscriber.getExpectedOutputs().stream()
        .collect( Collectors.groupingBy( sparkOperation -> {
          Optional<String> logicalId = sparkOperation.getLogicalOperation().map( Operation::getId );
          if ( executorsOutputStep.isPresent() && logicalId.equals( executorsOutputStep ) ) {
            LOG.logRowlevel( BaseMessages.getString( PKG, ROUTING_TO_MAIN, logicalId.orElse( UNKNOWN ) ) );
            return Route.MAIN;
          } else if ( outputRowsStep.isPresent() && logicalId.equals( outputRowsStep ) ) {
            LOG.logRowlevel( BaseMessages.getString( PKG, ROUTING_TO_RESULT_ROWS, logicalId.orElse( UNKNOWN ) ) );
            return Route.RESULT_ROWS;
          } else if ( resultFilesStep.isPresent() && logicalId.equals( resultFilesStep ) ) {
            LOG.logRowlevel( BaseMessages.getString( PKG, ROUTING_TO_FILES, logicalId.orElse( UNKNOWN ) ) );
            return Route.FILES;
          } else {
            LOG.logRowlevel( BaseMessages.getString( PKG, ROUTING_TO_NONE, logicalId.orElse( UNKNOWN ) ) );
            return Route.NONE;
          }
        } ) );

      // Log routing summary
      outputGroups.forEach( ( route, operations ) ->
        LOG.logDebug( BaseMessages.getString( PKG, ROUTE_HAS_OPERATIONS, route, operations.size() ) ) );

      Map<Route, Dataset<Row>> results = executeSubTransformation( input, subscriber );
      Dataset<Row> resultRows = results.get( Route.RESULT_ROWS );
      Dataset<Row> files = results.get( Route.FILES );

      LOG.logRowlevel( BaseMessages.getString( PKG, SUB_TRANS_EXECUTION_COMPLETED ) );

      // Add outputs to the appropriate step, if the appropriate hops aren't used then default the main output
      if ( Stream.of( Route.values() ).anyMatch( outputGroups::containsKey ) ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, ASSIGNING_DATASETS ) );
        int mainCount = outputGroups.getOrDefault( Route.MAIN, ImmutableList.of() ).size();
        int filesCount = outputGroups.getOrDefault( Route.FILES, ImmutableList.of() ).size();
        int resultRowsCount = outputGroups.getOrDefault( Route.RESULT_ROWS, ImmutableList.of() ).size();
        int noneCount = outputGroups.getOrDefault( Route.NONE, ImmutableList.of() ).size();

        LOG.logDebug( BaseMessages.getString( PKG, DISTRIBUTING_OUTPUTS, mainCount, filesCount, resultRowsCount, noneCount ) );

        outputGroups.getOrDefault( Route.MAIN, ImmutableList.of() )
          .forEach( output -> {
            LOG.logRowlevel( BaseMessages.getString( PKG, ADDING_TO_MAIN_ROUTE ) );
            subscriber.addDatasetOutput( output, input );
          } );
        outputGroups.getOrDefault( Route.FILES, ImmutableList.of() )
          .forEach( output -> {
            LOG.logRowlevel( BaseMessages.getString( PKG, ADDING_TO_FILES_ROUTE ) );
            subscriber.addDatasetOutput( output, files );
          } );
        outputGroups.getOrDefault( Route.RESULT_ROWS, ImmutableList.of() )
          .forEach( output -> {
            LOG.logRowlevel( BaseMessages.getString( PKG, ADDING_TO_RESULT_ROWS_ROUTE ) );
            subscriber.addDatasetOutput( output, resultRows );
          } );
        outputGroups.getOrDefault( Route.NONE, ImmutableList.of() )
          .forEach( output -> {
            LOG.logRowlevel( BaseMessages.getString( PKG, ADDING_TO_NONE_ROUTE ) );
            subscriber.addDatasetOutput( output, this.emptyDataset() );
          } );
      } else {
        LOG.logDebug( BaseMessages.getString( PKG, NO_SPECIFIC_ROUTING ) );
        subscriber.setDatasetOutput( resultRows );
      }

      long duration = System.currentTimeMillis() - startTime;
      LOG.logDebug( BaseMessages.getString( PKG, APPLY_COMPLETED_SUCCESSFULLY, duration ) );
    } catch ( Exception e ) {
      long duration = System.currentTimeMillis() - startTime;
      LOG.logError( BaseMessages.getString( PKG, APPLY_FAILED, duration, e.getMessage() ), e );
      throw e;
    }
  }

  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  protected Map<Route, Dataset<Row>> executeSubTransformation( Dataset<Row> dataset, Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_EXECUTE_SUB_TRANS ) );
    long startTime = System.currentTimeMillis();

    try {
      TransMeta transMeta = transExecutorMeta.getParentStepMeta().getParentTransMeta();
      LOG.logRowlevel( BaseMessages.getString( PKG, PARENT_TRANS_META_RETRIEVED, transMeta.getName() ) );

      String transformationPath;

      if ( transExecutorMeta.getFileName() != null ) {
        String rawFileName = transExecutorMeta.getFileName();
        transformationPath = transMeta.environmentSubstitute( rawFileName );
        LOG.logDebug( BaseMessages.getString( PKG, USING_FILE_BASED_PATH, transformationPath ) );
        if ( !rawFileName.equals( transformationPath ) ) {
          LOG.logRowlevel( BaseMessages.getString( PKG, ORIGINAL_PATH_BEFORE_SUBSTITUTION, rawFileName ) );
        }
      } else {
        String transName = transMeta.environmentSubstitute( transExecutorMeta.getTransName() );
        String directoryPath = transMeta.environmentSubstitute( transExecutorMeta.getDirectoryPath() );
        transformationPath = directoryPath + "/" + transName;
        LOG.logDebug( BaseMessages.getString( PKG, USING_REPOSITORY_BASED_PATH, transformationPath ) );
        LOG.logRowlevel( BaseMessages.getString( PKG, DIRECTORY, directoryPath ) );
        LOG.logRowlevel( BaseMessages.getString( PKG, TRANSFORMATION_NAME, transName ) );
      }

      LOG.logDebug( BaseMessages.getString( PKG, CREATING_SUB_TRANS_CONTEXT, transformationPath ) );
      long contextStartTime = System.currentTimeMillis();
      SparkEngineContext subTransContext = sparkEngineContext.createSubTransContext( transformationPath );
      long contextDuration = System.currentTimeMillis() - contextStartTime;
      LOG.logDebug( BaseMessages.getString( PKG, SUB_TRANS_CONTEXT_CREATED, contextDuration ) );

      LOG.logDebug( BaseMessages.getString( PKG, GENERATING_PARAMETER_MAPPINGS ) );
      long paramStartTime = System.currentTimeMillis();
      Map<String, Object> env = generateParamMapping( subTransContext );
      long paramDuration = System.currentTimeMillis() - paramStartTime;

      if ( !env.isEmpty() ) {
        LOG.logDebug( BaseMessages.getString( PKG, SETTING_PARAMETERS, env.size(), paramDuration ) );
        env.forEach( ( key, value ) -> LOG.logRowlevel( BaseMessages.getString( PKG, PARAMETER, key, value ) ) );
        subTransContext.setEnvironment( env );
      } else {
        LOG.logRowlevel( BaseMessages.getString( PKG, NO_PARAMETERS_TO_SET, paramDuration ) );
      }

      LOG.logDebug( BaseMessages.getString( PKG, SETTING_INITIAL_DATASET ) );
      if ( LOG.isRowLevel() ) { // count() runs a Spark job over everything upstream
        LOG.logRowlevel( BaseMessages.getString( PKG, INITIAL_DATASET_CONTAINS, dataset.count() ) );
      }
      subTransContext.setInitialDataset( dataset );

      LOG.logRowlevel( BaseMessages.getString( PKG, INITIALIZING_SUBSCRIBER_CONTEXT ) );
      subscriber.initializeContext( subTransContext, subTransContext.getTransformation() );
      LOG.logDebug( BaseMessages.getString( PKG, SUB_TRANS_CONTEXT_INITIALIZED ) );

      // Materialize the Sub Transformation
      LOG.logDebug( BaseMessages.getString( PKG, EXECUTING_SUB_TRANS ) );
      long execStartTime = System.currentTimeMillis();
      subTransContext.execute().get();
      long execDuration = System.currentTimeMillis() - execStartTime;
      LOG.logDebug( BaseMessages.getString( PKG, SUB_TRANS_EXECUTION_COMPLETED_IN_MS, execDuration ) );

      LOG.logDebug( BaseMessages.getString( PKG, RETRIEVING_RESULT_DATASET ) );
      long resultStartTime = System.currentTimeMillis();
      Dataset<Row> resultRows = subTransContext.getFinalDataset().orElse( this.emptyDataset() );
      long resultCount = resultRows.count(); // BACKLOG-27801 - use count() spark action (instead of collect) to materialize dataset
      long resultDuration = System.currentTimeMillis() - resultStartTime;
      LOG.logDebug( BaseMessages.getString( PKG, RESULT_DATASET_MATERIALIZED, resultCount, resultDuration ) );

      // Gather ResultFiles from Subtrans
      LOG.logDebug( BaseMessages.getString( PKG, GATHERING_RESULT_FILES ) );
      List<Row> fileList = new ArrayList<>();
      String fieldName = transExecutorMeta.getResultFilesFileNameField();
      LOG.logRowlevel( BaseMessages.getString( PKG, RESULT_FILES_FIELD_NAME, fieldName ) );

      List<StructField> fields = Arrays.asList( DataTypes.createStructField( fieldName, DataTypes.StringType, true ) );
      StructType structType = DataTypes.createStructType( fields );

      List<String> resultFiles = subTransContext.getResultFiles();
      LOG.logDebug( BaseMessages.getString( PKG, FOUND_RESULT_FILES, resultFiles.size() ) );
      for ( String file : resultFiles ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, RESULT_FILE, file ) );
        fileList.add( new KettleRow( structType, new Object[] { file } ) );
      }

      Dataset<Row> files = spark().createDataFrame( fileList, structType );
      LOG.logDebug( BaseMessages.getString( PKG, RESULT_FILES_DATASET_CREATED ) );

      // Construct Results Map for each Route
      Map<Route, Dataset<Row>> result = new HashMap<>();
      result.put( Route.RESULT_ROWS, resultRows );
      result.put( Route.FILES, files );

      long totalDuration = System.currentTimeMillis() - startTime;
      LOG.logDebug( BaseMessages.getString( PKG, SUB_TRANS_RESULTS_PACKAGED, totalDuration ) );
      LOG.logRowlevel( BaseMessages.getString( PKG, PERFORMANCE_BREAKDOWN, contextDuration, paramDuration, execDuration, resultDuration ) );

      return result;

    } catch ( Exception e ) {
      long totalDuration = System.currentTimeMillis() - startTime;
      LOG.logError( BaseMessages.getString( PKG, ERROR_EXECUTING_SUB_TRANS, totalDuration, e.getMessage() ), e );
      LOG.logError( BaseMessages.getString( PKG, EXCEPTION_TYPE, e.getClass().getName() ) );
      if ( e.getCause() != null ) {
        LOG.logError( BaseMessages.getString( PKG, CAUSED_BY, e.getCause().getClass().getName(), e.getCause().getMessage() ) );
      }
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
      //return empty datasets
      LOG.logDebug( BaseMessages.getString( PKG, RETURNING_EMPTY_DATASETS ) );
      Map<Route, Dataset<Row>> result = new HashMap<>();
      result.put( Route.RESULT_ROWS, this.emptyDataset() );
      result.put( Route.FILES, this.emptyDataset() );
      return result;
    }
  }

  /**
   * Purpose to resolve all of the substitution Parameters required by the Child Transform steps. This requires the
   * subTransContext to be updated with the resolved values. This is a helper method called from {@Link
   * executeTransform}
   * <p>
   * The order of precedence is: 1. If the Transform Exector Step has the "inherit all variable from transformation" set
   * to true then the following from left to right is the order of precedence: "Parent Transformation Parameters Tab" ->
   * "Transform Executor Step Parameters Tab" -> "Child Transformation Parameters Tab" 2. If the Transform Exector Step
   * has the "inherit all variable from transformation" set to false then the following from left to right is the order
   * of precedence (All Parent Parameters are ignored): "Transform Executor Step Parameters Tab" -> "Child
   * Transformation Parameters Tab"
   *
   * @param subTransContext - Required to get the child  Transform Metadata.
   * @return - Mapping between the parameters and there values required by the child transformation steps. We return a
   * map rather than setting subTransContext to support unit testing of {@TransExectorSparkOperation}
   */
  @VisibleForTesting
  // Had to change from private to support Unit testing
  protected Map<String, Object> generateParamMapping( SparkEngineContext subTransContext ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, STARTING_PARAM_MAPPING ) );

    // Get the used variables from the child transformation steps.
    TransMeta childTransformationTransMeta = MetaHelper.getTransMeta( subTransContext.getTransformation(), null );
    List<String> usedVariables = Arrays.asList( childTransformationTransMeta.listParameters() );
    LOG.logRowlevel( BaseMessages.getString( PKG, CHILD_TRANS_HAS_PARAMETERS, usedVariables.size(), usedVariables ) );

    // Get Parent Transformation Parameters from Parent Transform parameters tab.
    TransMeta parentTransMeta = transExecutorMeta.getParentStepMeta().getParentTransMeta();

    // Get TransExecutor Step Parameters and values from steps parameters tab.
    TransExecutorParameters transExecParams = transExecutorMeta.getParameters();
    List<String> keys = Arrays.asList( transExecParams.getVariable() );
    List<String> values = Arrays.asList( transExecParams.getInput() );
    LOG.logRowlevel( BaseMessages.getString( PKG, TRANS_EXEC_STEP_HAS_OVERRIDES, keys.size() ) );

    boolean inheritingAllVariables = transExecParams.isInheritingAllVariables();
    LOG.logDebug( BaseMessages.getString( PKG, INHERITING_ALL_VARIABLES, inheritingAllVariables ) );

    // Yes the Trans Executor Dialog will pass in nulls when the
    // the Static input value is left blank. So we need to replace them
    // with spaces.
    values.replaceAll(
      str -> {
        if ( str != null ) {
          return str;
        } else {
          LOG.logRowlevel( BaseMessages.getString( PKG, REPLACING_NULL_PARAMETER ) );
          return "";
        }
      }
    );

    // this is the map of params from the step UI
    Map<String, Object> env = IntStream.range( 0, keys.size() )
      .boxed()
      .collect( Collectors.toMap( keys::get, values::get ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, INITIAL_PARAM_MAP_CONTAINS, env.size() ) );

    // Loop through the variables used by the Child Transform steps and resolve any parameters
    // based on the above formala. See javadoc for this method.

    for ( String usedVariableName : usedVariables ) {
      String varVal = null;
      if ( env.containsKey( usedVariableName ) ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, PARAM_ALREADY_SET, usedVariableName ) );
        continue;
      } else if ( inheritingAllVariables ) {
        // Now try the Parent transform values. getParameterDefault Throws UnknownParamException
        varVal = getParameterFrom( parentTransMeta, usedVariableName );
      }
      // Finally try getting the parameter from the Child Transform
      if ( varVal == null && getParameterFrom( childTransformationTransMeta, usedVariableName ) != null ) {
        varVal = getParameterFrom( childTransformationTransMeta, usedVariableName );
        LOG.logRowlevel( BaseMessages.getString( PKG, USING_DEFAULT_FROM_CHILD, usedVariableName, varVal ) );
      }
      // Return Parameter Mapping
      env.put( usedVariableName, varVal );
    }

    if ( inheritingAllVariables ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, INHERITING_ADDITIONAL_PARAMS ) );
      for ( String name : parentTransMeta.listParameters() ) {
        if ( !env.containsKey( name ) ) {
          String value = getParameterFrom( parentTransMeta, name );
          env.put( name, value );
          LOG.logRowlevel( BaseMessages.getString( PKG, INHERITED_ADDITIONAL_PARAM, name, value ) );
        }
      }
    }

    LOG.logDebug( BaseMessages.getString( PKG, PARAM_MAPPING_COMPLETED, env.size() ) );
    return env;
  }

  private String getParameterFrom( TransMeta meta, String name ) {
    try {
      String value = meta.getParameterDefault( name );
      LOG.logRowlevel( BaseMessages.getString( PKG, RETRIEVED_PARAMETER_FROM_TRANS_META, name, meta.getName(), value ) );
      return value;
    } catch ( UnknownParamException e ) {
      // This will only happen if the implementing class actually throws the UnknownParamException
      // that the interface calls for. If this is the case the code in the try block will need
      // refactored.
      LOG.logError( BaseMessages.getString( PKG, UNKNOWN_PARAM_EXCEPTION, name, meta.getName(), e.getMessage() ) );
      LOG.logError( BaseMessages.getString( PKG, STACK_TRACE ), e );
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
      throw new SparkEngineException( e );
    }
  }

  protected enum Route {
    MAIN,
    FILES,
    RESULT_ROWS,
    NONE
  }
}
