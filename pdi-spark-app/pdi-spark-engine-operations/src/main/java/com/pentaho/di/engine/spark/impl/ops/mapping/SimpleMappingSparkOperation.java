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

package com.pentaho.di.engine.spark.impl.ops.mapping;

import com.pentaho.di.engine.spark.annotations.DatasetTunable;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.StepWithMappingMeta;
import org.pentaho.di.trans.Trans;
import org.pentaho.di.trans.step.BaseStep;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.mappinginput.MappingInput;
import org.pentaho.di.trans.steps.mappingoutput.MappingOutput;
import org.pentaho.di.trans.steps.simplemapping.SimpleMappingData;
import org.pentaho.di.trans.steps.simplemapping.SimpleMappingMeta;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;

/**
 * Spark Native Operation for the SimpleMapping step
 * <p>
 * This operation accepts one and only one input and output step. As such it behaves like any other regular step which
 * reads and writes rows of data. Does the mapping between the input step from the parent transformation to the input
 * placeholder step (MappingInput) of the subtransformation. Also the mapping between the output placeholder step from
 * the subtransformation to the parent transformation.
 * <p>
 * Created by fcamara on 6/21/18.
 */
@DatasetTunable
@SparkOperationMapping( stepIds = { "SimpleMapping" } )
public class SimpleMappingSparkOperation extends BaseSparkOperation {

  private static final long serialVersionUID = 4785124086739687511L;
  private static final LogChannelInterface LOG = new LogChannel( SimpleMappingSparkOperation.class );
  private static final Class<?> PKG = SimpleMappingSparkOperation.class;

  // Message keys for internationalization
  private static final String MSG_INITIALIZING_OPERATION = "SimpleMappingSparkOperation.InitializingOperation";
  private static final String MSG_SIMPLE_MAPPING_CONFIGURATION = "SimpleMappingSparkOperation.SimpleMappingConfiguration";
  private static final String MSG_STEP_NAME = "SimpleMappingSparkOperation.StepName";
  private static final String MSG_STEP_ID = "SimpleMappingSparkOperation.StepID";
  private static final String MSG_INHERITING_ALL_VARIABLES = "SimpleMappingSparkOperation.InheritingAllVariables";
  private static final String MSG_INITIALIZATION_COMPLETED = "SimpleMappingSparkOperation.InitializationCompleted";
  private static final String MSG_APPLYING_OPERATION = "SimpleMappingSparkOperation.ApplyingOperation";
  private static final String MSG_RETRIEVING_INPUT_DATASET = "SimpleMappingSparkOperation.RetrievingInputDataset";
  private static final String MSG_INPUT_DATASET_RETRIEVED = "SimpleMappingSparkOperation.InputDatasetRetrieved";
  private static final String MSG_SETTING_TRANSFORMATION_REPOSITORY = "SimpleMappingSparkOperation.SettingTransformationRepository";
  private static final String MSG_LOADING_MAPPING_TRANS_META = "SimpleMappingSparkOperation.LoadingMappingTransMeta";
  private static final String MSG_FAILED_LOAD_MAPPING_TRANS_META = "SimpleMappingSparkOperation.FailedLoadMappingTransMeta";
  private static final String MSG_MAPPING_TRANS_META_LOADED_SUCCESSFULLY = "SimpleMappingSparkOperation.MappingTransMetaLoadedSuccessfully";
  private static final String MSG_RETRIEVING_MAPPING_META = "SimpleMappingSparkOperation.RetrievingMappingMeta";
  private static final String MSG_GETTING_MAPPING_DATA = "SimpleMappingSparkOperation.GettingMappingData";
  private static final String MSG_FAILED_GET_MAPPING_DATA = "SimpleMappingSparkOperation.FailedGetMappingData";
  private static final String MSG_RETRIEVING_MAPPING_INPUT_STEP_NAME = "SimpleMappingSparkOperation.RetrievingMappingInputStepName";
  private static final String MSG_MAPPING_INPUT_STEP_NAME = "SimpleMappingSparkOperation.MappingInputStepName";
  private static final String MSG_RETRIEVING_INPUT_FIELD_MAPPINGS = "SimpleMappingSparkOperation.RetrievingInputFieldMappings";
  private static final String MSG_INPUT_MAPPING_COUNT = "SimpleMappingSparkOperation.InputMappingCount";
  private static final String MSG_INPUT_FIELD_MAPPINGS = "SimpleMappingSparkOperation.InputFieldMappings";
  private static final String MSG_FIELD_MAPPING = "SimpleMappingSparkOperation.FieldMapping";
  private static final String MSG_RETRIEVING_MAPPING_OUTPUT_STEP_NAME = "SimpleMappingSparkOperation.RetrievingMappingOutputStepName";
  private static final String MSG_MAPPING_OUTPUT_STEP_NAME = "SimpleMappingSparkOperation.MappingOutputStepName";
  private static final String MSG_RETRIEVING_OUTPUT_FIELD_MAPPINGS = "SimpleMappingSparkOperation.RetrievingOutputFieldMappings";
  private static final String MSG_OUTPUT_MAPPING_COUNT = "SimpleMappingSparkOperation.OutputMappingCount";
  private static final String MSG_OUTPUT_FIELD_MAPPINGS = "SimpleMappingSparkOperation.OutputFieldMappings";
  private static final String MSG_FINDING_MAPPING_INPUT_STEP_META = "SimpleMappingSparkOperation.FindingMappingInputStepMeta";
  private static final String MSG_INJECTING_DATA_STRUCTURE = "SimpleMappingSparkOperation.InjectingDataStructure";
  private static final String MSG_CONVERTING_SUB_TRANS_META = "SimpleMappingSparkOperation.ConvertingSubTransMeta";
  private static final String MSG_FAILED_CONVERT_SUB_TRANS_META = "SimpleMappingSparkOperation.FailedConvertSubTransMeta";
  private static final String MSG_SUB_TRANS_CONVERTED_SUCCESSFULLY = "SimpleMappingSparkOperation.SubTransConvertedSuccessfully";
  private static final String MSG_CREATING_INPUT_DATASET_MAPPING = "SimpleMappingSparkOperation.CreatingInputDatasetMapping";
  private static final String MSG_INPUT_DATASET_MAPPED = "SimpleMappingSparkOperation.InputDatasetMapped";
  private static final String MSG_CREATING_FIELD_MAPPINGS_HASH = "SimpleMappingSparkOperation.CreatingFieldMappingsHash";
  private static final String MSG_ADDED_INPUT_MAPPING = "SimpleMappingSparkOperation.AddedInputMapping";
  private static final String MSG_ADDED_OUTPUT_MAPPING = "SimpleMappingSparkOperation.AddedOutputMapping";
  private static final String MSG_EXECUTING_SUB_TRANS = "SimpleMappingSparkOperation.ExecutingSubTrans";
  private static final String MSG_SUB_TRANS_EXECUTION_COMPLETED = "SimpleMappingSparkOperation.SubTransExecutionCompleted";
  private static final String MSG_SETTING_OUTPUT_DATASET = "SimpleMappingSparkOperation.SettingOutputDataset";
  private static final String MSG_SUB_TRANS_RETURNED_NO_RESULTS = "SimpleMappingSparkOperation.SubTransReturnedNoResults";
  private static final String MSG_OPERATION_COMPLETED = "SimpleMappingSparkOperation.OperationCompleted";
  private static final String MSG_CREATING_MAPPING_DATA = "SimpleMappingSparkOperation.CreatingMappingData";
  private static final String MSG_BUILDING_SUB_TRANS_META = "SimpleMappingSparkOperation.BuildingSubTransMeta";
  private static final String MSG_SUB_TRANS_META_BUILT_SUCCESSFULLY = "SimpleMappingSparkOperation.SubTransMetaBuiltSuccessfully";
  private static final String MSG_ACTIVATING_PARAMETERS = "SimpleMappingSparkOperation.ActivatingParameters";
  private static final String MSG_PREPARING_SUB_TRANS_EXECUTION = "SimpleMappingSparkOperation.PreparingSubTransExecution";
  private static final String MSG_SUB_TRANS_PREPARATION_COMPLETED = "SimpleMappingSparkOperation.SubTransPreparationCompleted";
  private static final String MSG_FAILED_PREPARE_SUB_TRANS_EXECUTION = "SimpleMappingSparkOperation.FailedPrepareSubTransExecution";
  private static final String MSG_UNABLE_PREP_EXEC_OF_MAPPING = "SimpleMappingSparkOperation.UnableToPrepareExecutionOfMapping";
  private static final String MSG_FOUND_MAPPING_INPUTS_OUTPUTS = "SimpleMappingSparkOperation.FoundMappingInputsOutputs";
  private static final String MSG_VALIDATING_MAPPING_INPUTS_OUTPUTS = "SimpleMappingSparkOperation.ValidatingMappingInputsOutputs";
  private static final String MSG_MAPPING_VALIDATION_FAILED = "SimpleMappingSparkOperation.MappingValidationFailed";
  private static final String MSG_MAPPING_VALIDATION_COMPLETED = "SimpleMappingSparkOperation.MappingValidationCompleted";
  private static final String MSG_MAPPING_DATA_CREATED = "SimpleMappingSparkOperation.MappingDataCreated";

  private final transient StepMeta stepMeta;
  private final transient JavaSparkContext sparkContext;
  private final transient Transformation transformation;
  private final transient SparkEngineContext sparkEngineContext;
  private final SimpleMappingMeta meta;

  public SimpleMappingSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                      JavaSparkContext sparkContext,
                                      ExecutionContext executionContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZING_OPERATION, operation.getId() ) );

    this.transformation = transformation;
    this.stepMeta = stepMeta;
    this.sparkContext = sparkContext;
    this.sparkEngineContext = (SparkEngineContext) executionContext;
    this.meta = MetaHelper.getTypedStepMeta( stepMeta, SimpleMappingMeta.class );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_SIMPLE_MAPPING_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_NAME, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_ID, stepMeta.getStepID() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INHERITING_ALL_VARIABLES, meta.getMappingParameters().isInheritingAllVariables() ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZATION_COMPLETED ) );
  }

  /**
   * Factory Method invoked by Blueprint
   *
   * @return SparkOperationFactory
   */
  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( SimpleMappingSparkOperation::new );
  }

  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  @Override public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, MSG_APPLYING_OPERATION, getId() ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_RETRIEVING_INPUT_DATASET ) );
    Dataset<Row> input = subscriber.getDatasetInput().orElseGet( this::emptyDataset );
    LOG.logDebug( BaseMessages.getString( PKG, MSG_INPUT_DATASET_RETRIEVED ) );

    //let's create a repository so other steps can access to the sub-transformation metadata
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_SETTING_TRANSFORMATION_REPOSITORY ) );
    MappingHelper.setTransformationRepository( sparkEngineContext, meta );

    // load the transmeta with the variables defined in the mapping parameters
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_LOADING_MAPPING_TRANS_META ) );
    StepMeta mappingStepMeta = MappingHelper
      .loadMappingTransMeta( sparkContext, getUUID(), transformation, stepMeta,
        meta.getMappingParameters().isInheritingAllVariables() );
    if ( mappingStepMeta == null ) {
      LOG.logError( BaseMessages.getString( PKG, MSG_FAILED_LOAD_MAPPING_TRANS_META ) );
      return;
    }
    LOG.logDebug( BaseMessages.getString( PKG, MSG_MAPPING_TRANS_META_LOADED_SUCCESSFULLY ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_RETRIEVING_MAPPING_META ) );
    SimpleMappingMeta simpleMappingMeta =
      MetaHelper.getTypedStepMeta( mappingStepMeta, SimpleMappingMeta.class );

    //prepare the mapping execution
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_GETTING_MAPPING_DATA ) );
    SimpleMappingData simpleMappingData = getSimpleMappingData( mappingStepMeta, simpleMappingMeta );
    if ( simpleMappingData == null ) {
      LOG.logError( BaseMessages.getString( PKG, MSG_FAILED_GET_MAPPING_DATA ) );
      return;
    }

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_RETRIEVING_MAPPING_INPUT_STEP_NAME ) );
    String mappingInputStepname = MappingHelper.getMappingStepName( simpleMappingData.mappingTransMeta, true );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_MAPPING_INPUT_STEP_NAME, mappingInputStepname ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_RETRIEVING_INPUT_FIELD_MAPPINGS ) );
    Map<String, String> inputMapping = MappingHelper.getMappings( simpleMappingMeta.getInputMapping() );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INPUT_MAPPING_COUNT, inputMapping != null ? inputMapping.size() : 0 ) );

    if ( inputMapping != null && !inputMapping.isEmpty() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INPUT_FIELD_MAPPINGS ) );
      inputMapping.forEach( ( key, value ) -> LOG.logRowlevel( BaseMessages.getString( PKG, MSG_FIELD_MAPPING, key, value ) ) );
    }

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_RETRIEVING_MAPPING_OUTPUT_STEP_NAME ) );
    String mappingOutputStepname = MappingHelper.getMappingStepName( simpleMappingData.mappingTransMeta, false );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_MAPPING_OUTPUT_STEP_NAME, mappingOutputStepname ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_RETRIEVING_OUTPUT_FIELD_MAPPINGS ) );
    Map<String, String> outputMapping = MappingHelper.getMappings( simpleMappingMeta.getOutputMapping() );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_OUTPUT_MAPPING_COUNT, outputMapping != null ? outputMapping.size() : 0 ) );

    if ( outputMapping != null && !outputMapping.isEmpty() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_OUTPUT_FIELD_MAPPINGS ) );
      outputMapping.forEach( ( key, value ) -> LOG.logRowlevel( BaseMessages.getString( PKG, MSG_FIELD_MAPPING, key, value ) ) );
    }

    //inject the data structure at the mapping input step
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_FINDING_MAPPING_INPUT_STEP_META, mappingInputStepname ) );
    StepMeta mappingInputStepMeta = simpleMappingData.mappingTransMeta.findStep( mappingInputStepname );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INJECTING_DATA_STRUCTURE ) );
    MappingHelper.injectDataStructureInSubTransformation( stepMeta, mappingInputStepMeta,
      MetaHelper.getPrevStepFields( stepMeta.getParentTransMeta(), stepMeta.getName() ), inputMapping );

    //now just convert the subtransformation meta into transformation object and execute
    LOG.logDebug( BaseMessages.getString( PKG, MSG_CONVERTING_SUB_TRANS_META ) );
    Transformation subTransformation = TransMetaConverter.convert( simpleMappingData.mappingTransMeta );
    if ( subTransformation == null ) {
      LOG.logError( BaseMessages.getString( PKG, MSG_FAILED_CONVERT_SUB_TRANS_META ) );
      return;
    }
    LOG.logDebug( BaseMessages.getString( PKG, MSG_SUB_TRANS_CONVERTED_SUCCESSFULLY ) );

    // hash to pass the input rdd to respective step in the subtrans
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CREATING_INPUT_DATASET_MAPPING ) );
    Map<String, Dataset<Row>> inputs = new HashMap<>();
    inputs.put( mappingInputStepname, input );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INPUT_DATASET_MAPPED, mappingInputStepname ) );

    // hash to load all the mapping (I&O) and pass to the sub-transformation
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CREATING_FIELD_MAPPINGS_HASH ) );
    Map<String, Map<String, String>> mappings = new HashMap<>();
    // add mapping for the input step
    mappings.put( mappingInputStepname, inputMapping );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_ADDED_INPUT_MAPPING, mappingInputStepname ) );
    // add mapping for the output step
    mappings.put( mappingOutputStepname, outputMapping );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_ADDED_OUTPUT_MAPPING, mappingOutputStepname ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_EXECUTING_SUB_TRANS ) );
    Map<String, Dataset<Row>> results = MappingHelper
      .execute( sparkEngineContext, sparkContext, getUUID(), inputs, subscriber, subTransformation, mappings );

    if ( results != null && !results.isEmpty() && !results.values().isEmpty() ) {
      LOG.logDebug( BaseMessages.getString( PKG, MSG_SUB_TRANS_EXECUTION_COMPLETED, results.size() ) );
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_SETTING_OUTPUT_DATASET ) );
      subscriber.setDatasetOutput( results.values().stream().findFirst().get() );
    } else {
      LOG.logDebug( BaseMessages.getString( PKG, MSG_SUB_TRANS_RETURNED_NO_RESULTS ) );
      subscriber.setDatasetOutput( this.emptyDataset() );
    }

    LOG.logDebug( BaseMessages.getString( PKG, MSG_OPERATION_COMPLETED, getId() ) );
  }

  private SimpleMappingData getSimpleMappingData( StepMeta mappingStepMeta, SimpleMappingMeta simpleMappingMeta ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CREATING_MAPPING_DATA ) );

    final BaseStep step = Util.getTypedStep( mappingStepMeta, BaseStep.class ); // wrapped kettle SimpleMapping step
    SimpleMappingData simpleMappingData = (SimpleMappingData) step.getStepDataInterface();

    // load the sub-transformation metadata
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_BUILDING_SUB_TRANS_META ) );
    simpleMappingData.mappingTransMeta =
      MappingHelper.buildSubTransMeta( sparkEngineContext, mappingStepMeta.getParentTransMeta(), simpleMappingMeta );
    simpleMappingData.mappingTrans = new Trans( simpleMappingData.mappingTransMeta, step );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_SUB_TRANS_META_BUILT_SUCCESSFULLY ) );

    // Set the parameters values in the mapping.
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_ACTIVATING_PARAMETERS ) );
    StepWithMappingMeta.activateParams( simpleMappingData.mappingTrans, simpleMappingData.mappingTrans, step,
      simpleMappingData.mappingTransMeta.listParameters(), simpleMappingMeta.getMappingParameters().getVariable(),
      simpleMappingMeta.getMappingParameters().getInputField() );
    simpleMappingData.mappingTrans.setMappingStepName( getId() );

    try {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_PREPARING_SUB_TRANS_EXECUTION ) );
      simpleMappingData.mappingTrans.prepareExecution( null );
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_SUB_TRANS_PREPARATION_COMPLETED ) );
    } catch ( KettleException e ) {
      LOG.logError( BaseMessages.getString( PKG, MSG_FAILED_PREPARE_SUB_TRANS_EXECUTION, e.getMessage() ), e );
      OperationErrorEvent
        .sendEvent( sparkContext, getUUID(), BaseMessages.getString( PKG, MSG_UNABLE_PREP_EXEC_OF_MAPPING ) );
      return null;
    }

    MappingInput[] mappingInputs = simpleMappingData.mappingTrans.findMappingInput();
    MappingOutput[] mappingOutputs = simpleMappingData.mappingTrans.findMappingOutput();
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_FOUND_MAPPING_INPUTS_OUTPUTS, mappingInputs.length, mappingOutputs.length ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_VALIDATING_MAPPING_INPUTS_OUTPUTS ) );
    if ( !MappingHelper.validateMappings( sparkContext, mappingInputs, mappingOutputs, getUUID(), true ) ) {
      LOG.logError( BaseMessages.getString( PKG, MSG_MAPPING_VALIDATION_FAILED ) );
      return null;
    }
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_MAPPING_VALIDATION_COMPLETED ) );

    simpleMappingData.mappingInput = mappingInputs[ 0 ];
    simpleMappingData.mappingOutput = mappingOutputs[ 0 ];
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_MAPPING_DATA_CREATED ) );

    return simpleMappingData;
  }
}

