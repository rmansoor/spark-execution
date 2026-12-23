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
import com.pentaho.di.engine.spark.api.SparkOperation;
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
import org.pentaho.di.trans.steps.mapping.MappingData;
import org.pentaho.di.trans.steps.mapping.MappingIODefinition;
import org.pentaho.di.trans.steps.mapping.MappingMeta;
import org.pentaho.di.trans.steps.mappinginput.MappingInput;
import org.pentaho.di.trans.steps.mappingoutput.MappingOutput;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;

/**
 * Spark Native Operation for the Mapping step
 * <p>
 * This operation accepts one or more Mapping input and Mapping output steps. As such it behaves like any other
 * regular step
 * which reads and writes rows of data. Does the mapping between the input step from the parent transformation to the
 * respective input placeholder step (MappingInput) of the sub-transformation. Also the mapping between the
 * respective output placeholder
 * step from the subtransformation to the parent transformation.
 * <p>
 * Created by fcamara on 7/4/18.
 */
@DatasetTunable
@SparkOperationMapping( stepIds = { "Mapping" } )
public class MappingSparkOperation extends BaseSparkOperation {

  private static final long serialVersionUID = 8659757474924146564L;
  private static final LogChannelInterface LOG = new LogChannel( MappingSparkOperation.class );
  private static final Class<?> PKG = MappingSparkOperation.class;

  // Message keys for internationalization
  private static final String MSG_INITIALIZING_OPERATION = "MappingSparkOperation.InitializingOperation";
  private static final String MSG_MAPPING_CONFIGURATION = "MappingSparkOperation.MappingConfiguration";
  private static final String MSG_STEP_NAME = "MappingSparkOperation.StepName";
  private static final String MSG_STEP_ID = "MappingSparkOperation.StepID";
  private static final String MSG_INPUT_MAPPINGS_COUNT = "MappingSparkOperation.InputMappingsCount";
  private static final String MSG_OUTPUT_MAPPINGS_COUNT = "MappingSparkOperation.OutputMappingsCount";
  private static final String MSG_INHERITING_ALL_VARIABLES = "MappingSparkOperation.InheritingAllVariables";
  private static final String MSG_INITIALIZATION_COMPLETED = "MappingSparkOperation.InitializationCompleted";
  private static final String MSG_APPLYING_OPERATION = "MappingSparkOperation.ApplyingOperation";
  private static final String MSG_SETTING_TRANSFORMATION_REPOSITORY = "MappingSparkOperation.SettingTransformationRepository";
  private static final String MSG_LOADING_MAPPING_TRANS_META = "MappingSparkOperation.LoadingMappingTransMeta";
  private static final String MSG_FAILED_LOAD_MAPPING_TRANS_META = "MappingSparkOperation.FailedLoadMappingTransMeta";
  private static final String MSG_MAPPING_TRANS_META_LOADED_SUCCESSFULLY = "MappingSparkOperation.MappingTransMetaLoadedSuccessfully";
  private static final String MSG_RETRIEVING_MAPPING_META = "MappingSparkOperation.RetrievingMappingMeta";
  private static final String MSG_GETTING_MAPPING_DATA = "MappingSparkOperation.GettingMappingData";
  private static final String MSG_FOUND_MAPPING_INPUTS_OUTPUTS = "MappingSparkOperation.FoundMappingInputsOutputs";
  private static final String MSG_PROCESSING_INPUT_MAPPINGS = "MappingSparkOperation.ProcessingInputMappings";
  private static final String MSG_PROCESSING_INPUT_MAPPING = "MappingSparkOperation.ProcessingInputMapping";
  private static final String MSG_PROCESSING_NON_MAIN_DATA_PATH_INPUT = "MappingSparkOperation.ProcessingNonMainDataPathInput";
  private static final String MSG_UNABLE_TO_FIND_MAPPING_INPUT_STEP = "MappingSparkOperation.UnableToFindMappingInputStep";
  private static final String MSG_LOOKING_FOR_INPUT_STEP = "MappingSparkOperation.LookingForInputStep";
  private static final String MSG_UNABLE_FIND_SRC_INPUT_STEP = "MappingSparkOperation.UnableToFindSourceInputStep";
  private static final String MSG_ADDING_INPUT_DATASET_MAPPING = "MappingSparkOperation.AddingInputDatasetMapping";
  private static final String MSG_PROCESSING_MAIN_DATA_PATH_INPUT = "MappingSparkOperation.ProcessingMainDataPathInput";
  private static final String MSG_UNABLE_FIND_MAPPING_IO_STEP = "MappingSparkOperation.UnableToFindMappingIOStep";
  private static final String MSG_GETTING_FIELD_MAPPINGS_FOR_INPUT = "MappingSparkOperation.GettingFieldMappingsForInput";
  private static final String MSG_INPUT_FIELD_MAPPING_COUNT = "MappingSparkOperation.InputFieldMappingCount";
  private static final String MSG_INJECTING_DATA_STRUCTURE = "MappingSparkOperation.InjectingDataStructure";
  private static final String MSG_COMPLETED_PROCESSING_INPUT_MAPPINGS = "MappingSparkOperation.CompletedProcessingInputMappings";
  private static final String MSG_PROCESSING_OUTPUT_MAPPINGS = "MappingSparkOperation.ProcessingOutputMappings";
  private static final String MSG_PROCESSING_OUTPUT_MAPPING = "MappingSparkOperation.ProcessingOutputMapping";
  private static final String MSG_OUTPUT_FIELD_MAPPING_COUNT = "MappingSparkOperation.OutputFieldMappingCount";
  private static final String MSG_PROCESSING_NON_MAIN_DATA_PATH_OUTPUT = "MappingSparkOperation.ProcessingNonMainDataPathOutput";
  private static final String MSG_UNABLE_TO_FIND_MAPPING_OUTPUT_STEP = "MappingSparkOperation.UnableToFindMappingOutputStep";
  private static final String MSG_UNABLE_FIND_TRGT_OUTPUT_STEP = "MappingSparkOperation.UnableToFindTargetOutputStep";
  private static final String MSG_ADDING_OUTPUT_DATASET_MAPPING = "MappingSparkOperation.AddingOutputDatasetMapping";
  private static final String MSG_PROCESSING_MAIN_DATA_PATH_OUTPUT = "MappingSparkOperation.ProcessingMainDataPathOutput";
  private static final String MSG_COMPLETED_PROCESSING_OUTPUT_MAPPINGS = "MappingSparkOperation.CompletedProcessingOutputMappings";
  private static final String MSG_CONVERTING_SUB_TRANS_META = "MappingSparkOperation.ConvertingSubTransMeta";
  private static final String MSG_FAILED_CONVERT_SUB_TRANS_META = "MappingSparkOperation.FailedConvertSubTransMeta";
  private static final String MSG_SUB_TRANS_CONVERTED_SUCCESSFULLY = "MappingSparkOperation.SubTransConvertedSuccessfully";
  private static final String MSG_EXECUTING_SUB_TRANS = "MappingSparkOperation.ExecutingSubTrans";
  private static final String MSG_SUB_TRANS_EXECUTION_COMPLETED = "MappingSparkOperation.SubTransExecutionCompleted";
  private static final String MSG_SETTING_MAIN_DATA_PATH_OUTPUT = "MappingSparkOperation.SettingMainDataPathOutput";
  private static final String MSG_ADDING_DATASET_OUTPUT = "MappingSparkOperation.AddingDatasetOutput";
  private static final String MSG_SETTING_MAPPED_OUTPUTS = "MappingSparkOperation.SettingMappedOutputs";
  private static final String MSG_ADDING_DATASET_OUTPUT_MAPPED = "MappingSparkOperation.AddingDatasetOutputMapped";
  private static final String MSG_SUB_TRANS_RETURNED_NO_RESULTS = "MappingSparkOperation.SubTransReturnedNoResults";
  private static final String MSG_OPERATION_COMPLETED = "MappingSparkOperation.OperationCompleted";
  private static final String MSG_CANNOT_FIND_MAPPING_INPUT_STEP = "MappingSparkOperation.CannotFindMappingInputStep";
  private static final String MSG_FOUND_MAPPING_INPUT_STEP = "MappingSparkOperation.FoundMappingInputStep";
  private static final String MSG_MAPPING_INPUT_STEP_NOT_FOUND = "MappingSparkOperation.MappingInputStepNotFound";
  private static final String MSG_CANNOT_FIND_MAPPING_OUTPUT_STEP = "MappingSparkOperation.CannotFindMappingOutputStep";
  private static final String MSG_FOUND_MAPPING_OUTPUT_STEP = "MappingSparkOperation.FoundMappingOutputStep";
  private static final String MSG_MAPPING_OUTPUT_STEP_NOT_FOUND = "MappingSparkOperation.MappingOutputStepNotFound";
  private static final String MSG_CREATING_MAPPING_DATA = "MappingSparkOperation.CreatingMappingData";
  private static final String MSG_BUILDING_SUB_TRANS_META = "MappingSparkOperation.BuildingSubTransMeta";
  private static final String MSG_SUB_TRANS_META_BUILT_SUCCESSFULLY = "MappingSparkOperation.SubTransMetaBuiltSuccessfully";
  private static final String MSG_ACTIVATING_PARAMETERS = "MappingSparkOperation.ActivatingParameters";
  private static final String MSG_PREPARING_SUB_TRANS_EXECUTION = "MappingSparkOperation.PreparingSubTransExecution";
  private static final String MSG_SUB_TRANS_PREPARATION_COMPLETED = "MappingSparkOperation.SubTransPreparationCompleted";
  private static final String MSG_FAILED_PREPARE_SUB_TRANS_EXECUTION = "MappingSparkOperation.FailedPrepareSubTransExecution";
  private static final String MSG_UNABLE_PREP_EXEC_OF_MAPPING = "MappingSparkOperation.UnableToPrepareExecutionOfMapping";
  private static final String MSG_VALIDATING_MAPPING_INPUTS_OUTPUTS = "MappingSparkOperation.ValidatingMappingInputsOutputs";
  private static final String MSG_MAPPING_VALIDATION_FAILED = "MappingSparkOperation.MappingValidationFailed";
  private static final String MSG_MAPPING_VALIDATION_COMPLETED = "MappingSparkOperation.MappingValidationCompleted";

  private final transient StepMeta stepMeta;
  private final transient JavaSparkContext sparkContext;
  private final transient Transformation transformation;
  private final transient SparkEngineContext sparkEngineContext;
  private final MappingMeta meta;

  public MappingSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                JavaSparkContext sparkContext,
                                ExecutionContext executionContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZING_OPERATION, operation.getId() ) );

    this.transformation = transformation;
    this.stepMeta = stepMeta;
    this.sparkContext = sparkContext;
    this.sparkEngineContext = (SparkEngineContext) executionContext;
    this.meta = MetaHelper.getTypedStepMeta( stepMeta, MappingMeta.class );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_MAPPING_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_NAME, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_ID, stepMeta.getStepID() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INPUT_MAPPINGS_COUNT, meta.getInputMappings() != null ? meta.getInputMappings().size() : 0 ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_OUTPUT_MAPPINGS_COUNT, meta.getOutputMappings() != null ? meta.getOutputMappings().size() : 0 ) );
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
    return new SparkOperationFactory( MappingSparkOperation::new );
  }

  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  @Override public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, MSG_APPLYING_OPERATION, getId() ) );

    //let's create a repository so other steps can access to the sub-transformation metadata
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_SETTING_TRANSFORMATION_REPOSITORY ) );
    MappingHelper.setTransformationRepository( sparkEngineContext, meta );

    // load the stepmeta and the transmeta with the variables defined in the mapping parameters
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_LOADING_MAPPING_TRANS_META ) );
    StepMeta mappingStepMeta = MappingHelper
      .loadMappingTransMeta( sparkContext, getUUID(), transformation, stepMeta,
        meta.getMappingParameters().isInheritingAllVariables() );
    if ( mappingStepMeta == null ) {
      //something went wrong
      LOG.logError( BaseMessages.getString( PKG, MSG_FAILED_LOAD_MAPPING_TRANS_META ) );
      return;
    }
    LOG.logDebug( BaseMessages.getString( PKG, MSG_MAPPING_TRANS_META_LOADED_SUCCESSFULLY ) );

    // get the mapping meta with all the mapping
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_RETRIEVING_MAPPING_META ) );
    MappingMeta mappingMeta =
      MetaHelper.getTypedStepMeta( mappingStepMeta, MappingMeta.class );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_GETTING_MAPPING_DATA ) );
    MappingData mappingData = getMappingData( mappingStepMeta, mappingMeta );

    MappingInput[] mappingInputs = mappingData.mappingTrans.findMappingInput();
    MappingOutput[] mappingOutputs = mappingData.mappingTrans.findMappingOutput();
    LOG.logDebug( BaseMessages.getString( PKG, MSG_FOUND_MAPPING_INPUTS_OUTPUTS, mappingInputs.length, mappingOutputs.length ) );

    // hash to load all the mapping (I&O) and pass to the sub-transformation
    Map<String, Map<String, String>> mappings = new HashMap<>();

    Map<String, String> ioMapping;
    Map<String, Dataset<Row>> inputDatasetMapping = new HashMap<>();
    StepMeta mappingInputStepMeta;
    MappingInput mappingInput;

    LOG.logDebug( BaseMessages.getString( PKG, MSG_PROCESSING_INPUT_MAPPINGS, mappingMeta.getInputMappings().size() ) );
    for ( MappingIODefinition mappingIODefinition : mappingMeta.getInputMappings() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_PROCESSING_INPUT_MAPPING,
        mappingIODefinition.getInputStepname(), mappingIODefinition.getOutputStepname() ) );

      if ( !mappingIODefinition.isMainDataPath() ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_PROCESSING_NON_MAIN_DATA_PATH_INPUT ) );
        mappingInput = getMappingInputStep( mappingIODefinition.getOutputStepname(), mappingInputs );
        if ( mappingInput == null ) {
          LOG.logError( BaseMessages.getString( PKG, MSG_UNABLE_TO_FIND_MAPPING_INPUT_STEP, mappingIODefinition.getOutputStepname() ) );
          OperationErrorEvent
            .sendEvent( sparkContext, operationUUID,
              BaseMessages.getString( PKG, MSG_UNABLE_FIND_MAPPING_IO_STEP, mappingIODefinition.getOutputStepname() ) );
          return;
        }
        String inputStepName = mappingIODefinition.getInputStepname();
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_LOOKING_FOR_INPUT_STEP, inputStepName ) );
        SparkOperation
          operation =
          subscriber.getDatasetInputs().keySet().stream().filter( o -> o.getId().equals( inputStepName ) ).findFirst()
            .orElse( null );
        if ( operation == null ) {
          LOG.logError( BaseMessages.getString( PKG, MSG_UNABLE_FIND_SRC_INPUT_STEP, inputStepName ) );
          OperationErrorEvent
            .sendEvent( sparkContext, operationUUID,
              BaseMessages.getString( PKG, MSG_UNABLE_FIND_SRC_INPUT_STEP, inputStepName ) );
          return;
        }
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_ADDING_INPUT_DATASET_MAPPING, inputStepName, mappingIODefinition.getOutputStepname() ) );
        inputDatasetMapping.put( mappingIODefinition.getOutputStepname(),
          subscriber.getDatasetInputs().get( operation ) );
      } else {
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_PROCESSING_MAIN_DATA_PATH_INPUT ) );
        mappingInput = mappingInputs[ 0 ];
        inputDatasetMapping
          .put( mappingInputs[ 0 ].getStepname(), subscriber.getDatasetInput().orElseGet( this::emptyDataset ) );
      }

      // inject the data structure at the mapping input step
      mappingInputStepMeta = mappingData.mappingTransMeta.findStep( mappingInput.getStepname() );
      if ( operation == null ) {
        OperationErrorEvent
          .sendEvent( sparkContext, operationUUID,
            BaseMessages.getString( PKG, MSG_UNABLE_FIND_MAPPING_IO_STEP, mappingInput.getStepname() ) );
        return;
      }
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_GETTING_FIELD_MAPPINGS_FOR_INPUT ) );
      ioMapping =
        MappingHelper
          .getMappings( mappingIODefinition );
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INPUT_FIELD_MAPPING_COUNT, ioMapping.size() ) );

      // more than one inputs
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INJECTING_DATA_STRUCTURE, mappingInput.getStepname() ) );
      MappingHelper.injectDataStructureInSubTransformation( stepMeta, mappingInputStepMeta,
        mappingIODefinition.getInputStepname() != null
          ? MetaHelper.getRowMeta( stepMeta.getParentTransMeta(), mappingIODefinition.getInputStepname() )
          : MetaHelper.getPrevStepFields( stepMeta.getParentTransMeta(), stepMeta.getName() ), ioMapping );
      // add the mapping to the hash to pass to the sub-transformation
      mappings.put( mappingInput.getStepname(), ioMapping );
    }
    LOG.logDebug( BaseMessages.getString( PKG, MSG_COMPLETED_PROCESSING_INPUT_MAPPINGS ) );

    HashMap<String, String> outputDatasetMapping = new HashMap<>();
    boolean outputMainDataPath = false;
    MappingOutput mappingOutput;

    LOG.logDebug( BaseMessages.getString( PKG, MSG_PROCESSING_OUTPUT_MAPPINGS, mappingMeta.getOutputMappings().size() ) );
    for ( MappingIODefinition mappingIODefinition : mappingMeta.getOutputMappings() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_PROCESSING_OUTPUT_MAPPING,
        mappingIODefinition.getInputStepname(), mappingIODefinition.getOutputStepname() ) );

      ioMapping = MappingHelper.getMappings( mappingIODefinition );
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_OUTPUT_FIELD_MAPPING_COUNT, ioMapping.size() ) );

      outputMainDataPath = mappingIODefinition.isMainDataPath();
      if ( !outputMainDataPath ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_PROCESSING_NON_MAIN_DATA_PATH_OUTPUT ) );
        mappingOutput = getMappingOutputStep( mappingIODefinition.getInputStepname(), mappingOutputs );
        if ( mappingOutput == null ) {
          LOG.logError( BaseMessages.getString( PKG, MSG_UNABLE_TO_FIND_MAPPING_OUTPUT_STEP, mappingIODefinition.getInputStepname() ) );
          OperationErrorEvent
            .sendEvent( sparkContext, operationUUID,
              BaseMessages.getString( PKG, MSG_UNABLE_FIND_MAPPING_IO_STEP, mappingIODefinition.getInputStepname() ) );
          return;
        }
        if ( stepMeta.getParentTransMeta().findStep( mappingIODefinition.getOutputStepname() ) == null ) {
          LOG.logError( BaseMessages.getString( PKG, MSG_UNABLE_FIND_TRGT_OUTPUT_STEP, mappingIODefinition.getOutputStepname() ) );
          OperationErrorEvent
            .sendEvent( sparkContext, operationUUID,
              BaseMessages
                .getString( PKG, MSG_UNABLE_FIND_TRGT_OUTPUT_STEP, mappingIODefinition.getOutputStepname() ) );
          return;
        }
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_ADDING_OUTPUT_DATASET_MAPPING,
          mappingIODefinition.getOutputStepname(), mappingIODefinition.getInputStepname() ) );
        outputDatasetMapping.put( mappingIODefinition.getOutputStepname(), mappingIODefinition.getInputStepname() );
        // add the mapping to the hash to pass to the sub-transformation
        mappings.put( mappingOutput.getStepname(), ioMapping );
      } else {
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_PROCESSING_MAIN_DATA_PATH_OUTPUT ) );
        mappings.put( mappingOutputs[ 0 ].getStepname(), ioMapping );
      }
    }
    LOG.logDebug( BaseMessages.getString( PKG, MSG_COMPLETED_PROCESSING_OUTPUT_MAPPINGS ) );

    //now just convert the subtransformation meta into transformation object and execute
    LOG.logDebug( BaseMessages.getString( PKG, MSG_CONVERTING_SUB_TRANS_META ) );
    Transformation subTransformation = TransMetaConverter.convert( mappingData.mappingTransMeta );
    if ( subTransformation == null ) {
      LOG.logError( BaseMessages.getString( PKG, MSG_FAILED_CONVERT_SUB_TRANS_META ) );
      return;
    }
    LOG.logDebug( BaseMessages.getString( PKG, MSG_SUB_TRANS_CONVERTED_SUCCESSFULLY ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_EXECUTING_SUB_TRANS, inputDatasetMapping.size() ) );
    Map<String, Dataset<Row>> results = MappingHelper
      .execute( sparkEngineContext, sparkContext, getUUID(), inputDatasetMapping, subscriber, subTransformation,
        mappings );

    if ( results != null && !results.isEmpty() ) {
      LOG.logDebug( BaseMessages.getString( PKG, MSG_SUB_TRANS_EXECUTION_COMPLETED, results.size() ) );
      if ( outputMainDataPath ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_SETTING_MAIN_DATA_PATH_OUTPUT ) );
        subscriber.getExpectedOutputs()
          .forEach( output -> {
            LOG.logRowlevel( BaseMessages.getString( PKG, MSG_ADDING_DATASET_OUTPUT, output.getId() ) );
            subscriber
              .addDatasetOutput( output, results.values().stream().findFirst().orElse( this.emptyDataset() ) );
          });
      } else {
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_SETTING_MAPPED_OUTPUTS ) );
        subscriber.getExpectedOutputs()
          .forEach( output -> {
            String mappedOutput = outputDatasetMapping.get( output.getId() );
            LOG.logRowlevel( BaseMessages.getString( PKG, MSG_ADDING_DATASET_OUTPUT_MAPPED, output.getId(), mappedOutput ) );
            subscriber.addDatasetOutput( output,
              results.get( mappedOutput ) );
          });
      }
    } else {
      LOG.logDebug( BaseMessages.getString( PKG, MSG_SUB_TRANS_RETURNED_NO_RESULTS ) );
      subscriber.setDatasetOutput( this.emptyDataset() );
    }

    LOG.logDebug( BaseMessages.getString( PKG, MSG_OPERATION_COMPLETED, getId() ) );
  }

  private MappingInput getMappingInputStep( String stepName, MappingInput[] mappingInputs ) {
    if ( stepName == null || stepName.isEmpty() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CANNOT_FIND_MAPPING_INPUT_STEP ) );
      return null;
    }

    for ( MappingInput mappingInput : mappingInputs ) {
      if ( stepName.equals( mappingInput.getStepname() ) ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_FOUND_MAPPING_INPUT_STEP, stepName ) );
        return mappingInput;
      }
    }
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_MAPPING_INPUT_STEP_NOT_FOUND, stepName ) );
    return null;
  }

  private MappingOutput getMappingOutputStep( String stepName, MappingOutput[] mappingOutputs ) {
    if ( stepName == null || stepName.isEmpty() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CANNOT_FIND_MAPPING_OUTPUT_STEP ) );
      return null;
    }

    for ( MappingOutput mappingOutput : mappingOutputs ) {
      if ( stepName.equals( mappingOutput.getStepname() ) ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_FOUND_MAPPING_OUTPUT_STEP, stepName ) );
        return mappingOutput;
      }
    }
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_MAPPING_OUTPUT_STEP_NOT_FOUND, stepName ) );
    return null;
  }

  private MappingData getMappingData( StepMeta mappingStepMeta, MappingMeta mappingMeta ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CREATING_MAPPING_DATA ) );

    final BaseStep step = Util.getTypedStep( mappingStepMeta, BaseStep.class );
    MappingData mappingData = (MappingData) step.getStepDataInterface();

    // load the sub-transformation metadata
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_BUILDING_SUB_TRANS_META ) );
    mappingData.mappingTransMeta =
      MappingHelper.buildSubTransMeta( sparkEngineContext, mappingStepMeta.getParentTransMeta(), mappingMeta );
    mappingData.mappingTrans = new Trans( mappingData.mappingTransMeta, step );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_SUB_TRANS_META_BUILT_SUCCESSFULLY ) );

    // Set the parameters values in the mapping.
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_ACTIVATING_PARAMETERS ) );
    StepWithMappingMeta.activateParams( mappingData.mappingTrans, mappingData.mappingTrans, step,
      mappingData.mappingTransMeta.listParameters(), mappingMeta.getMappingParameters().getVariable(),
      mappingMeta.getMappingParameters().getInputField() );
    mappingData.mappingTrans.setMappingStepName( getId() );

    try {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_PREPARING_SUB_TRANS_EXECUTION ) );
      mappingData.mappingTrans.prepareExecution( null );
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_SUB_TRANS_PREPARATION_COMPLETED ) );
    } catch ( KettleException e ) {
      LOG.logError( BaseMessages.getString( PKG, MSG_FAILED_PREPARE_SUB_TRANS_EXECUTION, e.getMessage() ), e );
      OperationErrorEvent
        .sendEvent( sparkContext, getUUID(), BaseMessages.getString( PKG, MSG_UNABLE_PREP_EXEC_OF_MAPPING ) );
      return null;
    }

    MappingInput[] mappingInputs = mappingData.mappingTrans.findMappingInput();
    MappingOutput[] mappingOutputs = mappingData.mappingTrans.findMappingOutput();
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_VALIDATING_MAPPING_INPUTS_OUTPUTS ) );
    if ( !MappingHelper.validateMappings( sparkContext, mappingInputs, mappingOutputs, getUUID(), false ) ) {
      LOG.logError( BaseMessages.getString( PKG, MSG_MAPPING_VALIDATION_FAILED ) );
      return null;
    }
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_MAPPING_VALIDATION_COMPLETED ) );

    return mappingData;
  }
}
