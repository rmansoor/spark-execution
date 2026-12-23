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
import com.pentaho.di.engine.spark.annotations.DatasetTunable;
import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.functions.KettleToSparkRowFunction;
import com.pentaho.di.engine.spark.impl.functions.SparkToKettleRowFunction;
import com.pentaho.di.engine.spark.spi.RowUtil;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.pentaho.di.core.RowSet;
import org.pentaho.di.core.exception.KettleStepException;
import org.pentaho.di.core.injection.bean.BeanInjectionInfo;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.core.util.Utils;
import org.pentaho.di.core.xml.XMLHandler;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransHopMeta;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.BaseStep;
import org.pentaho.di.trans.step.RowHandler;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.step.StepMetaInjectionInterface;
import org.pentaho.di.trans.step.StepMetaInterface;
import org.pentaho.di.trans.steps.metainject.MetaInjectData;
import org.pentaho.di.trans.steps.metainject.MetaInjectMeta;
import org.pentaho.di.trans.steps.rowsfromresult.RowsFromResultMeta;
import org.pentaho.di.trans.steps.rowstoresult.RowsToResultMeta;

import java.io.BufferedOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Spark Native Operation for MetaInject
 * <p>
 * This operation supports Meta Data Injection inside AEL Spark
 * <p>
 * Created by apreto on 2018/05/28, based on MDI PoC by fcamara and TransExecutor by ccaspanello
 */
@SuppressWarnings( "PackageAccessibility" )
@DatasetTunable
@SparkOperationMapping( stepIds = { "MetaInject" } )
public class MetaInjectSparkOperation extends BaseSparkOperation {

  private static final LogChannelInterface LOG = new LogChannel( MetaInjectSparkOperation.class );
  private static final String HDFS_PREFIX = "hdfs://";

  // messages
  private static final String INITIALIZING_OPERATION = "MetaInjectSparkOperation.InitializingOperation";
  private static final String META_INJECT_CONFIGURED = "MetaInjectSparkOperation.MetaInjectConfigured";
  private static final String TRANSFORMATION_FILE = "MetaInjectSparkOperation.TransformationFile";
  private static final String TRANSFORMATION_NAME = "MetaInjectSparkOperation.TransformationName";
  private static final String DIRECTORY_PATH = "MetaInjectSparkOperation.DirectoryPath";
  private static final String TARGET_FILE = "MetaInjectSparkOperation.TargetFile";
  private static final String NO_EXECUTION_MODE = "MetaInjectSparkOperation.NoExecutionMode";
  private static final String STREAM_SOURCE_STEP = "MetaInjectSparkOperation.StreamSourceStep";
  private static final String STREAM_TARGET_STEP = "MetaInjectSparkOperation.StreamTargetStep";
  private static final String SOURCE_STEP_NAME = "MetaInjectSparkOperation.SourceStepName";
  private static final String INITIALIZATION_COMPLETED = "MetaInjectSparkOperation.InitializationCompleted";
  private static final String APPLYING_OPERATION = "MetaInjectSparkOperation.ApplyingOperation";
  private static final String EXECUTE_INJECTED_TRANSFORMATION = "MetaInjectSparkOperation.ExecuteInjectedTransformation";
  private static final String CREATING_INJECTED_SUB_TRANS = "MetaInjectSparkOperation.CreatingInjectedSubTrans";
  private static final String INJECTED_SUB_TRANS_CREATED = "MetaInjectSparkOperation.InjectedSubTransCreated";
  private static final String FINDING_INPUT_DATASET = "MetaInjectSparkOperation.FindingInputDataset";
  private static final String INPUT_DATASET_FOUND = "MetaInjectSparkOperation.InputDatasetFound";
  private static final String EXECUTING_INJECTED_SUB_TRANS = "MetaInjectSparkOperation.ExecutingInjectedSubTrans";
  private static final String INJECTED_SUB_TRANS_COMPLETED = "MetaInjectSparkOperation.InjectedSubTransCompleted";
  private static final String EXECUTION_SKIPPED = "MetaInjectSparkOperation.ExecutionSkipped";
  private static final String OPERATION_COMPLETED_IN = "MetaInjectSparkOperation.OperationCompletedIn";
  private static final String STARTING_CREATION = "MetaInjectSparkOperation.StartingCreation";
  private static final String STREAM_SOURCE_STEP_NAME = "MetaInjectSparkOperation.StreamSourceStepName";
  private static final String PROCESSING_INPUT_DATASETS = "MetaInjectSparkOperation.ProcessingInputDatasets";
  private static final String COLLECTED_METADATA = "MetaInjectSparkOperation.CollectedMetadata";
  private static final String STEP_ROW_COUNT = "MetaInjectSparkOperation.StepRowCount";
  private static final String SETTING_NO_EXECUTION_MODE = "MetaInjectSparkOperation.SettingNoExecutionMode";
  private static final String SUB_TRANS_METADATA_BUILT = "MetaInjectSparkOperation.SubTransMetadataBuilt";
  private static final String FILLING_INJECTION_MAPS = "MetaInjectSparkOperation.FillingInjectionMaps";
  private static final String INJECTION_MAPS_FILLED = "MetaInjectSparkOperation.InjectionMapsFilled";
  private static final String STREAMING_MODE_ENABLED = "MetaInjectSparkOperation.StreamingModeEnabled";
  private static final String STREAMING_MODE_DISABLED = "MetaInjectSparkOperation.StreamingModeDisabled";
  private static final String ROW_HANDLER_CONFIGURED = "MetaInjectSparkOperation.RowHandlerConfigured";
  private static final String TARGET_FILE_HDFS = "MetaInjectSparkOperation.TargetFileHDFS";
  private static final String TARGET_FILE_LOCAL = "MetaInjectSparkOperation.TargetFileLocal";
  private static final String PERFORMING_METADATA_INJECTION = "MetaInjectSparkOperation.PerformingMetadataInjection";
  private static final String METADATA_INJECTION_COMPLETED = "MetaInjectSparkOperation.MetadataInjectionCompleted";
  private static final String SAVING_TO_HDFS = "MetaInjectSparkOperation.SavingToHDFS";
  private static final String TRANSFORMATION_SAVED_HDFS = "MetaInjectSparkOperation.TransformationSavedHDFS";
  private static final String INJECTING_INPUT_STEP = "MetaInjectSparkOperation.InjectingInputStep";
  private static final String INJECTING_OUTPUT_STEP = "MetaInjectSparkOperation.InjectingOutputStep";
  private static final String INJECTED_TRANSFORMATION_STEPS = "MetaInjectSparkOperation.InjectedTransformationSteps";
  private static final String ERROR_DURING_INJECTION = "MetaInjectSparkOperation.ErrorDuringInjection";
  private static final String EXCEPTION_TYPE = "MetaInjectSparkOperation.ExceptionType";
  private static final String CAUSED_BY = "MetaInjectSparkOperation.CausedBy";
  private static final String RETURNING_INJECTED_TRANSFORMATION = "MetaInjectSparkOperation.ReturningInjectedTransformation";
  private static final String FINDING_INPUT_FOR_STREAM_SOURCE = "MetaInjectSparkOperation.FindingInputForStreamSource";
  private static final String INPUT_DATASET_FOUND_YES = "MetaInjectSparkOperation.InputDatasetFoundYes";
  private static final String INPUT_DATASET_FOUND_NO = "MetaInjectSparkOperation.InputDatasetFoundNo";
  private static final String EXECUTING_INJECTED_SUB_TRANS_ID = "MetaInjectSparkOperation.ExecutingInjectedSubTransId";
  private static final String CREATING_SUB_TRANS_CONTEXT = "MetaInjectSparkOperation.CreatingSubTransContext";
  private static final String SUB_TRANS_CONTEXT_CREATED = "MetaInjectSparkOperation.SubTransContextCreated";
  private static final String SETTING_ENVIRONMENT = "MetaInjectSparkOperation.SettingEnvironment";
  private static final String SETTING_INITIAL_DATASET = "MetaInjectSparkOperation.SettingInitialDataset";
  private static final String INITIALIZING_SUBSCRIBER_CONTEXT = "MetaInjectSparkOperation.InitializingSubscriberContext";
  private static final String MATERIALIZING_SUB_TRANS = "MetaInjectSparkOperation.MaterializingSubTrans";
  private static final String SUB_TRANS_MATERIALIZATION_COMPLETED = "MetaInjectSparkOperation.SubTransMaterializationCompleted";
  private static final String SUB_TRANS_RETURNED_ROWS = "MetaInjectSparkOperation.SubTransReturnedRows";
  private static final String SUB_TRANS_COMPLETED_IN = "MetaInjectSparkOperation.SubTransCompletedIn";
  private static final String ERROR_EXECUTING_SUB_TRANS = "MetaInjectSparkOperation.ErrorExecutingSubTrans";
  private static final String BUILDING_SUB_TRANS_METADATA = "MetaInjectSparkOperation.BuildingSubTransMetadata";
  private static final String USING_FILE_PATH = "MetaInjectSparkOperation.UsingFilePath";
  private static final String USING_DIRECTORY_NAME = "MetaInjectSparkOperation.UsingDirectoryName";
  private static final String SUB_TRANS_METADATA_BUILT_FROM_PATH = "MetaInjectSparkOperation.SubTransMetadataBuiltFromPath";
  private static final String CHECKING_INPUT_STEP_INJECTION = "MetaInjectSparkOperation.CheckingInputStepInjection";
  private static final String INPUT_STEP_INJECTION_NOT_NEEDED_NO_STREAMING = "MetaInjectSparkOperation.InputStepInjectionNotNeededNoStreaming";
  private static final String INPUT_STREAMING = "MetaInjectSparkOperation.InputStreaming";
  private static final String INPUT_STEP_INJECTION_NOT_NEEDED_STREAMING_STEP = "MetaInjectSparkOperation.InputStepInjectionNotNeededStreamingStep";
  private static final String INPUT_STEP_INJECTION_NOT_NEEDED_EXISTING_STEPS = "MetaInjectSparkOperation.InputStepInjectionNotNeededExistingSteps";
  private static final String INJECTING_ROWS_FROM_RESULT = "MetaInjectSparkOperation.InjectingRowsFromResult";
  private static final String INPUT_STEP_FIELD_COUNT = "MetaInjectSparkOperation.InputStepFieldCount";
  private static final String INPUT_STEP_INJECTED_CONNECTED = "MetaInjectSparkOperation.InputStepInjectedConnected";
  private static final String CHECKING_OUTPUT_STEP_INJECTION = "MetaInjectSparkOperation.CheckingOutputStepInjection";
  private static final String OUTPUT_STEP_INJECTION_NOT_NEEDED_NO_RESULT = "MetaInjectSparkOperation.OutputStepInjectionNotNeededNoResult";
  private static final String OUTPUT_RESULT_STEP = "MetaInjectSparkOperation.OutputResultStep";
  private static final String OUTPUT_STEP_INJECTION_NOT_NEEDED_ROWS_TO_RESULT = "MetaInjectSparkOperation.OutputStepInjectionNotNeededRowsToResult";
  private static final String OUTPUT_STEP_INJECTION_NOT_NEEDED_EXISTING_STEPS = "MetaInjectSparkOperation.OutputStepInjectionNotNeededExistingSteps";
  private static final String INJECTING_ROWS_TO_RESULT = "MetaInjectSparkOperation.InjectingRowsToResult";
  private static final String OUTPUT_STEP_INJECTED_CONNECTED = "MetaInjectSparkOperation.OutputStepInjectedConnected";
  private static final String SAVING_INJECTED_TRANSFORMATION_TO_HDFS = "MetaInjectSparkOperation.SavingInjectedTransformationToHDFS";
  private static final String TRANSFORMATION_FILE_SAVED_IN = "MetaInjectSparkOperation.TransformationFileSavedIn";
  private static final String FAILED_TO_SAVE_TO_HDFS = "MetaInjectSparkOperation.FailedToSaveToHDFS";
  private static final String NO_ROW_METADATA_FOR_STEP = "MetaInjectSparkOperation.NoRowMetadataForStep";
  private static final String UNSUPPORTED_RH_GETROW_METHOD = "MetaInjectSparkOperation.UnsupportedRHGetRowMethod";
  private static final String UNSUPPORTED_RH_PUTROW_METHOD = "MetaInjectSparkOperation.UnsupportedRHPutRowMethod";
  private static final String UNSUPPORTED_RH_PUTERROR_METHOD = "MetaInjectSparkOperation.UnsupportedRHPutErrorMethod";

  private static Class<?> PKG = MetaInjectSparkOperation.class;
  private static String INJECTED_INPUT_STEP_NAME = "InternalAELMDIInputStep";
  private static String INJECTED_OUTPUT_STEP_NAME = "InternalAELMDIOutputStep";
  private final JavaSparkContext sparkContext;
  private final SparkEngineContext sparkEngineContext;
  private final MetaInjectMeta metaInjectMeta;
  private MetricsAccumulator metricsAccumulator = MetricsAccumulator.empty();
  private StepMeta stepMeta;


  /**
   * Default Constructor
   * <p>
   * Called by reflection in {@link SparkOperationFactory}
   */
  @SuppressWarnings( "unused" )
  @VisibleForTesting
  protected MetaInjectSparkOperation(
    Operation operation, Transformation transformation, StepMeta stepMeta, JavaSparkContext sparkContext,
    ExecutionContext executionContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    this.metaInjectMeta = MetaHelper.getTypedStepMeta( stepMeta, MetaInjectMeta.class );
    this.sparkContext = sparkContext;
    this.sparkEngineContext = (SparkEngineContext) executionContext;
    this.stepMeta = stepMeta;

    LOG.logRowlevel( BaseMessages.getString( PKG, META_INJECT_CONFIGURED ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, TRANSFORMATION_FILE, metaInjectMeta.getFileName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, TRANSFORMATION_NAME, metaInjectMeta.getTransName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, DIRECTORY_PATH, metaInjectMeta.getDirectoryPath() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, TARGET_FILE, metaInjectMeta.getTargetFile() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, NO_EXECUTION_MODE, metaInjectMeta.isNoExecution() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, STREAM_SOURCE_STEP, metaInjectMeta.getStreamSourceStepname() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, STREAM_TARGET_STEP, metaInjectMeta.getStreamTargetStepname() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, SOURCE_STEP_NAME, metaInjectMeta.getSourceStepName() ) );

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }


  /**
   * Factory Method invoked by Blueprint
   *
   * @return SparkOperationFactory
   */
  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( MetaInjectSparkOperation::new, SparkToKettleRowFunction::new,
      KettleToSparkRowFunction::new );
  }

  // Helper method, fills the HashMaps containing injection information on a MetaInjectData object, based on
  // its transMeta field. Replicates code on kettle step MetaInject.init().
  // HashMaps stepInjectionMetasMap and stepInjectionMap of object passed as argument are filled, based on its transMeta
  protected static void fillInjectionMaps( MetaInjectData metaInjectData ) {

    // stepInjectionMetasMap is new way of injection (uses annotations), stepInjectionMap is old/deprecated one
    metaInjectData.stepInjectionMetasMap = new HashMap<String, StepMetaInterface>();
    metaInjectData.stepInjectionMap = new HashMap<String, StepMetaInjectionInterface>();

    metaInjectData.transMeta.getUsedSteps().forEach( stepMeta -> {
      StepMetaInterface meta = stepMeta.getStepMetaInterface();
      // new injection info
      if ( BeanInjectionInfo.isInjectionSupported( meta.getClass() ) ) {
        metaInjectData.stepInjectionMetasMap.put( stepMeta.getName(), meta );
      }
      // old injection info
      StepMetaInjectionInterface injectionInterface = meta.getStepMetaInjectionInterface();
      if ( injectionInterface != null ) {
        metaInjectData.stepInjectionMap.put( stepMeta.getName(), injectionInterface );
      }
    } );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_OPERATION, getId() ) );
    long startTime = System.currentTimeMillis();

    // checks if we will execute the injected transformation, or just generate a .ktr file with it
    boolean doExecute = doExecuteInjectedTransformation();
    LOG.logRowlevel( BaseMessages.getString( PKG, EXECUTE_INJECTED_TRANSFORMATION, doExecute ) );

    // will perform all metadata injection (wrapping a kettle MetaInject) and return an injected Transformation obj
    // will also save the generated transformation to a .ktr file, if the MetaInject corresponding option is set
    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_INJECTED_SUB_TRANS ) );
    Transformation injectedSubTrans = createInjectedSubTransformation( subscriber );
    LOG.logRowlevel( BaseMessages.getString( PKG, INJECTED_SUB_TRANS_CREATED ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, FINDING_INPUT_DATASET ) );
    Dataset<Row> input = findInputDataset( subscriber );
    LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_DATASET_FOUND ) );

    // Execute the injected transformation, supports ETL MDI streaming feature (pass rows between parent and sub-trans)
    Dataset<Row> results;
    if ( doExecute ) {
      LOG.logDebug( BaseMessages.getString( PKG, EXECUTING_INJECTED_SUB_TRANS ) );
      results = executeInjectedSubTransformation( input, injectedSubTrans, subscriber );
      LOG.logDebug( BaseMessages.getString( PKG, INJECTED_SUB_TRANS_COMPLETED ) );
    } else {
      LOG.logDebug( BaseMessages.getString( PKG, EXECUTION_SKIPPED ) );
      results = this.emptyDataset();
    }
    subscriber.setDatasetOutput( results );

    long elapsedTime = System.currentTimeMillis() - startTime;
    LOG.logDebug( BaseMessages.getString( PKG, OPERATION_COMPLETED_IN, elapsedTime, getId() ) );
  }


  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  // determines if the injected transformation should be not only generated but also be executed,
  // based on "NoExecution" option of MetaInject
  protected boolean doExecuteInjectedTransformation() {
    return !metaInjectMeta.isNoExecution();
  }

  // performs injection logic (calling wrapped MetaInject class) and returns an injected Transformation object
  protected Transformation createInjectedSubTransformation( Subscriber subscriber ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, STARTING_CREATION ) );

    TransMeta transMeta = metaInjectMeta.getParentStepMeta().getParentTransMeta();
    final BaseStep step = Util.getTypedStep( stepMeta, BaseStep.class );
    MetaInjectData metaInjectData = (MetaInjectData) step.getStepDataInterface();
    MetaInjectMeta metaInjectMeta = (MetaInjectMeta) step.getStepMetaInterface();

    // We need to know here if there is a streaming step so we do **NOT** call collect() these input rows
    String streamSourceStepName = metaInjectMeta.getStreamSourceStepname();
    LOG.logRowlevel( BaseMessages.getString( PKG, STREAM_SOURCE_STEP_NAME, streamSourceStepName ) );

    // gets all steps except the streamSourceStepName (it is not used for metaInjection), calls collect() and
    // put them on a Map, to be used later in RowIterator.getRowFrom() by the kettle MetaInject wrapped step,
    // to get rows from a specific step
    Set<Map.Entry<SparkOperation, Dataset<Row>>> inputs = subscriber.getDatasetInputs().entrySet();
    LOG.logRowlevel( BaseMessages.getString( PKG, PROCESSING_INPUT_DATASETS, inputs.size() ) );

    Map<String, List<Row>> metaDataToInject = inputs.stream()
      .filter( entry -> !entry.getKey().getId().equals( streamSourceStepName ) )
      .collect( Collectors.toMap( entry -> entry.getKey().getId(), entry -> entry.getValue().collectAsList() ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, COLLECTED_METADATA, metaDataToInject.size() ) );
    for ( Map.Entry<String, List<Row>> entry : metaDataToInject.entrySet() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, STEP_ROW_COUNT, entry.getKey(), entry.getValue().size() ) );
    }

    Map<String, RowMetaInterface> rowMetaToInject = inputs.stream()
      .filter( entry -> !entry.getKey().getId().equals( streamSourceStepName ) )
      .collect( Collectors.toMap( entry -> entry.getKey().getId(),
        entry -> MetaHelper.getRowMeta( transMeta, entry.getKey().getId() ) ) );

    // Init kettle step - we will set it to *NOT* execute, we just want the Transformation object already injected.
    LOG.logRowlevel( BaseMessages.getString( PKG, SETTING_NO_EXECUTION_MODE ) );
    metaInjectMeta.setNoExecution( true );
    metaInjectData.transMeta = buildSubTransMeta();
    LOG.logRowlevel( BaseMessages.getString( PKG, SUB_TRANS_METADATA_BUILT, metaInjectData.transMeta.getName() ) );

    // fills metaInjectData.stepInjectionMetasMap and metaInjectData.stepInjectionMap HashMaps, later used for
    // the actual injection on our kettle wrapped step.processRow(). Fills them based on metaInjectData.transMeta .
    LOG.logRowlevel( BaseMessages.getString( PKG, FILLING_INJECTION_MAPS ) );
    fillInjectionMaps( metaInjectData );
    LOG.logRowlevel( BaseMessages.getString( PKG, INJECTION_MAPS_FILLED,
      metaInjectData.stepInjectionMetasMap.size(), metaInjectData.stepInjectionMap.size() ) );

    // setup ETL MDI streaming info and fill metaInjectData relevant fields.
    if ( streamSourceStepName != null && !Utils.isEmpty( streamSourceStepName ) ) {
      metaInjectData.streaming = true;
      metaInjectData.streamingSourceStepname = streamSourceStepName;
      metaInjectData.streamingTargetStepname = metaInjectMeta.getStreamTargetStepname();
      LOG.logRowlevel( BaseMessages.getString( PKG, STREAMING_MODE_ENABLED,
        streamSourceStepName, metaInjectMeta.getStreamTargetStepname() ) );
    } else {
      metaInjectData.streaming = false;
      LOG.logRowlevel( BaseMessages.getString( PKG, STREAMING_MODE_DISABLED ) );
    }

    MetricsAccumulator accumulators = subscriber.getMetricsAccumulator();

    // sets a RowIterator capable to inject the RowMeta and implement the getRowFrom( RowSet rowSet )
    step.setRowHandler( new RowIterator( metaDataToInject, rowMetaToInject, accumulators ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, ROW_HANDLER_CONFIGURED ) );

    try {
      String targetFileName = null;
      // save generated injected transformation functionality
      // using SparkAPI when hdfs://, otherwise do it with code on step.processRow()
      if ( !Utils.isEmpty( metaInjectMeta.getTargetFile() )
        && metaInjectMeta.getTargetFile().toLowerCase().startsWith( HDFS_PREFIX ) ) {
        targetFileName = metaInjectMeta.getTargetFile();
        LOG.logRowlevel( BaseMessages.getString( PKG, TARGET_FILE_HDFS, targetFileName ) );
        metaInjectMeta.setTargetFile( "" ); // makes step.processRow() ignore the file
      } else if ( !Utils.isEmpty( metaInjectMeta.getTargetFile() ) ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, TARGET_FILE_LOCAL, metaInjectMeta.getTargetFile() ) );
      }

      // calls processRow() to do the injection and store the injected transformation on metaInjectData.transMeta
      LOG.logRowlevel( BaseMessages.getString( PKG, PERFORMING_METADATA_INJECTION ) );
      step.processRow( metaInjectMeta, metaInjectData );
      LOG.logRowlevel( BaseMessages.getString( PKG, METADATA_INJECTION_COMPLETED ) );

      if ( targetFileName != null ) { // using SparkAPI for processing hdfs://
        metaInjectMeta.setTargetFile( targetFileName ); // puts back previous value of targetFile
        LOG.logDebug( BaseMessages.getString( PKG, SAVING_TO_HDFS, targetFileName ) );
        saveInjectedTransformationKtrFileToHDFS( metaInjectData.transMeta, targetFileName );
        LOG.logDebug( BaseMessages.getString( PKG, TRANSFORMATION_SAVED_HDFS ) );
      }

      // Adds a step to injected trans if needed, "RowsFromResult", for AEL MDI Streaming of input, using initialRdd
      LOG.logRowlevel( BaseMessages.getString( PKG, INJECTING_INPUT_STEP ) );
      injectInputStep( metaInjectData.transMeta, transMeta, streamSourceStepName,
        metaInjectMeta.getStreamTargetStepname() );

      // Adds a step to injected trans if needed, "RowsToResult", for AEL MDI Streaming of output, using finalRdd
      LOG.logRowlevel( BaseMessages.getString( PKG, INJECTING_OUTPUT_STEP ) );
      injectOutputStep( metaInjectData.transMeta, metaInjectMeta.getSourceStepName() );

      LOG.logRowlevel( BaseMessages.getString( PKG, INJECTED_TRANSFORMATION_STEPS, metaInjectData.transMeta.nrSteps() ) );

    } catch ( Exception e ) {
      LOG.logError( BaseMessages.getString( PKG, ERROR_DURING_INJECTION, getId(), e.getMessage() ), e );
      LOG.logError( BaseMessages.getString( PKG, EXCEPTION_TYPE, e.getClass().getName() ) );
      if ( e.getCause() != null ) {
        LOG.logError( BaseMessages.getString( PKG, CAUSED_BY, e.getCause().getMessage() ) );
      }
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
    }

    LOG.logRowlevel( BaseMessages.getString( PKG, RETURNING_INJECTED_TRANSFORMATION ) );
    // returns the injected transformation, ready to be run.
    return TransMetaConverter.convert( metaInjectData.transMeta );
  }


  // Find out the correct input Dataset to be passed to subtrans, based on MDI step metadata. Returns an emptyDataset
  // if none.
  protected Dataset<Row> findInputDataset( Subscriber subscriber ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, FINDING_INPUT_FOR_STREAM_SOURCE, metaInjectMeta.getStreamSourceStepname() ) );

    Dataset<Row> result = subscriber.getDatasetInputs().entrySet().stream()
      .filter( entry -> entry.getKey().getId().equals( metaInjectMeta.getStreamSourceStepname() ) )
      .map( entry -> entry.getValue() )
      .findFirst()
      .orElse( this.emptyDataset() );

    if ( result != this.emptyDataset() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_DATASET_FOUND_YES ) );
    } else {
      LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_DATASET_FOUND_NO ) );
    }
    return result;
  }


  // executes an injected sub-transformation, supports ETL MDI Streaming (pass rows between parent/subtrans)
  // using subtrans initialDataset (passed as parameter) and finalDataset for input/output
  // performs a collect() on sparkEngineContext.getFinalDataset() and returns the result rows
  protected Dataset<Row> executeInjectedSubTransformation( Dataset<Row> input, Transformation transformation,
                                                           Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, EXECUTING_INJECTED_SUB_TRANS_ID, transformation.getId() ) );
    long startTime = System.currentTimeMillis();

    try {
      LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_SUB_TRANS_CONTEXT ) );
      SparkEngineContext subTransContext = sparkEngineContext.createSubTransContext( transformation );
      LOG.logRowlevel( BaseMessages.getString( PKG, SUB_TRANS_CONTEXT_CREATED ) );

      // should we do the parameters replace stuff also performed on TransExecutor.genParamMapping() ?
      Map<String, Object> env = sparkEngineContext.getEnvironment();
      if ( !env.isEmpty() ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, SETTING_ENVIRONMENT, env.size() ) );
        subTransContext.setEnvironment( env );
      }

      LOG.logRowlevel( BaseMessages.getString( PKG, SETTING_INITIAL_DATASET ) );
      subTransContext.setInitialDataset( input );

      LOG.logRowlevel( BaseMessages.getString( PKG, INITIALIZING_SUBSCRIBER_CONTEXT ) );
      subscriber.initializeContext( subTransContext, subTransContext.getTransformation() );

      // Materialize the Sub Transformation
      LOG.logDebug( BaseMessages.getString( PKG, MATERIALIZING_SUB_TRANS ) );
      subTransContext.execute().get();
      LOG.logDebug( BaseMessages.getString( PKG, SUB_TRANS_MATERIALIZATION_COMPLETED ) );

      // return resulting rows from the sub-transformation execution.
      Dataset<Row> result = subTransContext.getFinalDataset().orElse( this.emptyDataset() );
      List<Row> resultRows = result.collectAsList(); // BACKLOG-27801 - review need for collect

      LOG.logRowlevel( BaseMessages.getString( PKG, SUB_TRANS_RETURNED_ROWS, resultRows.size() ) );

      long elapsedTime = System.currentTimeMillis() - startTime;
      LOG.logDebug( BaseMessages.getString( PKG, SUB_TRANS_COMPLETED_IN, elapsedTime ) );

      return resultRows.isEmpty() ? this.emptyDataset()
        : SparkSession.builder().getOrCreate().createDataFrame( resultRows, resultRows.get( 0 ).schema() );

    } catch ( Exception e ) {
      LOG.logError( BaseMessages.getString( PKG, ERROR_EXECUTING_SUB_TRANS, getId(), e.getMessage() ), e );
      LOG.logError( BaseMessages.getString( PKG, EXCEPTION_TYPE, e.getClass().getName() ) );
      if ( e.getCause() != null ) {
        LOG.logError( BaseMessages.getString( PKG, CAUSED_BY, e.getCause().getMessage() ) );
      }
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
      return this.emptyDataset();
    }
  }


  // helper method, returns a TransMeta for the sub-transformation. Similar code on TransExecutorSparkOperation.
  protected TransMeta buildSubTransMeta() {
    LOG.logRowlevel( BaseMessages.getString( PKG, BUILDING_SUB_TRANS_METADATA ) );

    TransMeta transMeta = metaInjectMeta.getParentStepMeta().getParentTransMeta();
    String transformationPath;

    if ( metaInjectMeta.getFileName() != null ) {
      transformationPath = transMeta.environmentSubstitute( metaInjectMeta.getFileName() );
      LOG.logRowlevel( BaseMessages.getString( PKG, USING_FILE_PATH, transformationPath ) );
    } else {
      String transName = transMeta.environmentSubstitute( metaInjectMeta.getTransName() );
      String directoryPath = transMeta.environmentSubstitute( metaInjectMeta.getDirectoryPath() );
      transformationPath = directoryPath + "/" + transName;
      LOG.logRowlevel( BaseMessages.getString( PKG, USING_DIRECTORY_NAME, transformationPath ) );
    }

    Map<String, Transformation> subTransMap =
      (Map<String, Transformation>) sparkEngineContext.getTransformation().getConfig().get( "SubTransformations" );

    LOG.logRowlevel( BaseMessages.getString( PKG, SUB_TRANS_METADATA_BUILT_FROM_PATH, transformationPath ) );
    return MetaHelper.getTransMeta( subTransMap.get( transformationPath ), null );
  }


  // Inject a input step if needed (e.g., if subTransStreamTargetStep is not RowsFromStream/RowsFromResult)
  // if it is, left unchanged. in it is not, add a RowsFromResult with RowMeta from parentTransStreamSourceStep
  protected void injectInputStep( TransMeta injectedTransMeta, TransMeta parentTrans,
                                  String parentTransStreamSourceStep, String subTransStreamTargetStep ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, CHECKING_INPUT_STEP_INJECTION ) );

    // checks if ETL MDI step is configured to accept input from parent
    if ( parentTransStreamSourceStep == null || subTransStreamTargetStep == null
      || Utils.isEmpty( parentTransStreamSourceStep ) || Utils.isEmpty( subTransStreamTargetStep ) ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_STEP_INJECTION_NOT_NEEDED_NO_STREAMING ) );
      return;
    }

    LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_STREAMING, parentTransStreamSourceStep, subTransStreamTargetStep ) );

    // check if subTransTargetStep is already a RecordsFromStream or RowsFromResult. If it is, no additional wiring needed
    StepMeta inTargetStepMeta = injectedTransMeta.findStep( subTransStreamTargetStep );
    if ( inTargetStepMeta == null || inTargetStepMeta.getStepID().equals( "RecordsFromStream" )
      || inTargetStepMeta.getStepID().equals( "RowsFromResult" ) ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_STEP_INJECTION_NOT_NEEDED_STREAMING_STEP ) );
      return;
    }

    // check if there steps other than subTransTargetStep of type RowsFromResult or RecordsFromStream, use them if yes
    long existingStreamSteps = injectedTransMeta.getUsedSteps().stream()
      .filter( s -> !s.getName().equals( subTransStreamTargetStep ) )
      .filter( s -> s.getStepID().equals( "RecordsFromStream" ) || s.getStepID().equals( "RowsFromResult" ) )
      .count();

    if ( existingStreamSteps > 0 || injectedTransMeta.findStep( INJECTED_INPUT_STEP_NAME ) != null ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_STEP_INJECTION_NOT_NEEDED_EXISTING_STEPS, existingStreamSteps ) );
      return;
    }

    LOG.logDebug( BaseMessages.getString( PKG, INJECTING_ROWS_FROM_RESULT, INJECTED_INPUT_STEP_NAME ) );

    // get row meta from parent transformation specific step
    RowMetaInterface inRowMeta = MetaHelper.getRowMeta( parentTrans, parentTransStreamSourceStep );
    String[] fieldNames = inRowMeta.getFieldNames();
    LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_STEP_FIELD_COUNT, fieldNames.length ) );

    int[] fieldTypes = new int[ fieldNames.length ];
    int[] fieldsLength = new int[ fieldNames.length ];
    int[] fieldsPrecision = new int[ fieldNames.length ];
    for ( int i = 0; i < fieldNames.length; i++ ) {
      ValueMetaInterface vmi = inRowMeta.getValueMeta( i );
      fieldTypes[ i ] = vmi.getType();
      fieldsLength[ i ] = vmi.getLength();
      fieldsPrecision[ i ] = vmi.getPrecision();
    }

    // create RowsFromResult step w/ RowMeta from parent trans specific step
    RowsFromResultMeta inTypedStepMeta = new RowsFromResultMeta();
    inTypedStepMeta.setFieldname( fieldNames );
    inTypedStepMeta.setType( fieldTypes );
    inTypedStepMeta.setLength( fieldsLength );
    inTypedStepMeta.setPrecision( fieldsPrecision );
    // create step meta
    StepMeta inStepMeta = new StepMeta( "RowsFromResult", INJECTED_INPUT_STEP_NAME, inTypedStepMeta );
    inStepMeta.setLocation( 10, 10 ); // make it appear on ui
    inStepMeta.setDraw( true );
    inStepMeta.setStepMetaInterface( inTypedStepMeta );
    inTypedStepMeta.setParentStepMeta( inStepMeta );

    injectedTransMeta.addStep( inStepMeta );
    inStepMeta.setParentTransMeta( injectedTransMeta );

    // connect the RowsFromResult step we just created w/ the target input step on subtrans
    TransHopMeta inHopMeta = new TransHopMeta();
    inHopMeta.setFromStep( inStepMeta );
    inHopMeta.setToStep( inTargetStepMeta );
    inHopMeta.setEnabled( true );
    injectedTransMeta.addTransHop( inHopMeta );

    LOG.logDebug( BaseMessages.getString( PKG, INPUT_STEP_INJECTED_CONNECTED, INJECTED_INPUT_STEP_NAME, subTransStreamTargetStep ) );
  }


  // create a RowsToResult step to send data to parent transformation, if needed
  protected void injectOutputStep( TransMeta injectedTransMeta, String subTransResultStep ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, CHECKING_OUTPUT_STEP_INJECTION ) );

    // check if ETL MDI step is configured to output its rows to parent trans.
    if ( subTransResultStep == null || Utils.isEmpty( subTransResultStep ) ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, OUTPUT_STEP_INJECTION_NOT_NEEDED_NO_RESULT ) );
      return;
    }

    LOG.logRowlevel( BaseMessages.getString( PKG, OUTPUT_RESULT_STEP, subTransResultStep ) );

    // check if subTransResultStep is already a RowsToResult. If it is, no additional wiring needed
    StepMeta outSourceStepMeta = injectedTransMeta.findStep( subTransResultStep );
    if ( outSourceStepMeta == null || outSourceStepMeta.getStepID().equals( "RowsToResult" ) ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, OUTPUT_STEP_INJECTION_NOT_NEEDED_ROWS_TO_RESULT ) );
      return;
    }

    // check if there steps other than subTransResultStep of type RowsToResult, use them in this case
    long existingResultSteps = injectedTransMeta.getUsedSteps().stream()
      .filter( s -> !s.getName().equals( subTransResultStep ) )
      .filter( s -> s.getStepID().equals( "RowsToResult" ) )
      .count();

    if ( existingResultSteps > 0 || injectedTransMeta.findStep( INJECTED_OUTPUT_STEP_NAME ) != null ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, OUTPUT_STEP_INJECTION_NOT_NEEDED_EXISTING_STEPS, existingResultSteps ) );
      return;
    }

    LOG.logDebug( BaseMessages.getString( PKG, INJECTING_ROWS_TO_RESULT, INJECTED_OUTPUT_STEP_NAME ) );

    // find out the result step, add a new RowsToResult step and connect it to our out step
    RowsToResultMeta outTypedStepMeta = new RowsToResultMeta();
    StepMeta outStepMeta = new StepMeta( "RowsToResult", INJECTED_OUTPUT_STEP_NAME, outTypedStepMeta );
    outStepMeta.setLocation( 1000, 10 );
    outStepMeta.setDraw( true );
    outStepMeta.setStepMetaInterface( outTypedStepMeta );
    outTypedStepMeta.setParentStepMeta( outStepMeta );
    // connect RowsToResult step just created w/ the step that is actually configured to send its result rows to parent
    injectedTransMeta.addStep( outStepMeta );
    TransHopMeta outHopMeta = new TransHopMeta();
    outHopMeta.setFromStep( outSourceStepMeta );
    outHopMeta.setToStep( outStepMeta );
    outHopMeta.setEnabled( true );
    injectedTransMeta.addTransHop( outHopMeta );

    LOG.logDebug( BaseMessages.getString( PKG, OUTPUT_STEP_INJECTED_CONNECTED, subTransResultStep, INJECTED_OUTPUT_STEP_NAME ) );
  }


  // saves the generated injected transformation to a file using spark API (supports HDFS, local files, etc)
  protected void saveInjectedTransformationKtrFileToHDFS( TransMeta subTransMeta, String pathName ) throws Exception {
    LOG.logDebug( BaseMessages.getString( PKG, SAVING_INJECTED_TRANSFORMATION_TO_HDFS, pathName ) );
    long startTime = System.currentTimeMillis();

    try ( BufferedOutputStream bos = new BufferedOutputStream(
      FileSystem.get( sparkContext.hadoopConfiguration() ).create( new Path( pathName ) ) ) ) {
      bos.write( XMLHandler.getXMLHeader().getBytes( StandardCharsets.UTF_8 ) );
      bos.write( subTransMeta.getXML().getBytes( StandardCharsets.UTF_8 ) );

      long elapsedTime = System.currentTimeMillis() - startTime;
      LOG.logDebug( BaseMessages.getString( PKG, TRANSFORMATION_FILE_SAVED_IN, elapsedTime, pathName ) );
    } catch ( Exception e ) {
      LOG.logError( BaseMessages.getString( PKG, FAILED_TO_SAVE_TO_HDFS, pathName ), e );
      throw e;
    }
  }


  // ROW handler inner class, used on wrapped MetaInject step
  // implements getRowFrom(), gets this from the Maps passed on constructor
  protected static class RowIterator implements RowHandler {
    Map<String, List<Row>> metaDataToInject;
    Map<String, RowMetaInterface> rowMetaToInject;
    Map<String, Iterator<Row>> metaDataIterators;
    MetricsAccumulator metricsAccumulator;

    public RowIterator( Map<String, List<Row>> metaDataToInject, Map<String, RowMetaInterface> rowMetaToInject,
                        MetricsAccumulator metricsAccumulator ) {
      this.metaDataToInject = metaDataToInject;
      this.rowMetaToInject = rowMetaToInject;
      this.metaDataIterators = new HashMap<>();
      this.metricsAccumulator = metricsAccumulator;
      // init the iterators
      metaDataToInject.keySet().stream()
        .forEach( k -> metaDataIterators.put( k, metaDataToInject.get( k ).iterator() ) );
    }

    @Override public Object[] getRow() {
      throw new UnsupportedOperationException(
        BaseMessages.getString( PKG, UNSUPPORTED_RH_GETROW_METHOD, this.getClass().getName() ) );
    }

    @Override public Object[] getRowFrom( RowSet rowSet ) throws KettleStepException {
      String stepName = rowSet.getOriginStepName();

      RowMetaInterface rowMeta = rowMetaToInject.get( stepName );
      // null here happens when getting row from MDI streaming input, unsupported now, return empty object array.
      if ( rowMeta == null ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, NO_ROW_METADATA_FOR_STEP, stepName ) );
        return new Object[] {};
      }

      rowSet.setRowMeta( rowMeta );
      Iterator<Row> iterator = metaDataIterators.get( stepName );
      if ( metricsAccumulator != null && iterator != null && iterator.hasNext() ) {
        metricsAccumulator.addRowIn();
      }

      return iterator.hasNext() ? RowUtil.getObjects( iterator.next() ) : null;
    }


    @Override public void putRow( RowMetaInterface rowMeta, Object[] row ) {
      throw new UnsupportedOperationException(
        BaseMessages.getString( PKG, UNSUPPORTED_RH_PUTROW_METHOD, this.getClass().getName() ) );
    }

    @Override public void putError( RowMetaInterface rowMeta, Object[] row, long nrErrors, String errorDescriptions,
                                    String fieldNames, String errorCodes ) throws KettleStepException {
      throw new KettleStepException(
        BaseMessages.getString( PKG, UNSUPPORTED_RH_PUTERROR_METHOD, this.getClass().getName(), errorDescriptions ) );
    }
  }

}
