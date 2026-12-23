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

import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.repository.TransformationRepository;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder;
import org.pentaho.di.core.ObjectLocationSpecificationMethod;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.repository.StringObjectId;
import org.pentaho.di.trans.StepWithMappingMeta;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.mapping.MappingIODefinition;
import org.pentaho.di.trans.steps.mapping.MappingValueRename;
import org.pentaho.di.trans.steps.mappinginput.MappingInput;
import org.pentaho.di.trans.steps.mappinginput.MappingInputMeta;
import org.pentaho.di.trans.steps.mappingoutput.MappingOutput;

import java.io.File;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * Mapping Steps common methods
 */
public class MappingHelper {
  private static final Class<?> PKG = MappingHelper.class;

  private static final String SUBTRANSFORMATION_KEY = "SubTransformations";

  private static final String MSG_NO_MAPPING_SPECIFIED = "SimpleMappingSparkOperation.NoMappingSpecified";
  private static final String MSG_UNABLE_LOAD_MAPPING_TRANSF =
    "SimpleMappingSparkOperation.UnableLoadMappingTransformation";
  private static final String MSG_AT_LEAST_ONE_INPUT_MAPPING_NEED =
    "SimpleMappingSparkOperation.AtLeastOneInputMappingNeed";
  private static final String MSG_AT_MOST_ONE_INPUT_MAPPING_NEED =
    "SimpleMappingSparkOperation.AtMostOneInputMappingNeed";
  private static final String MSG_AT_LEAST_ONE_OUTPUT_MAPPING_NEED =
    "SimpleMappingSparkOperation.AtLeastOneOutputMappingNeed";
  private static final String MSG_AT_MOST_ONE_OUTPUT_MAPPING_NEED =
    "SimpleMappingSparkOperation.AtMostOneOutputMappingNeed";

  private static final String STEP_ID_MAPPING_INPUT = "MappingInput";
  private static final String STEP_ID_MAPPING_OUTPUT = "MappingOutput";

  private MappingHelper() {
    // Private constructor prevents instantiation of a util type class.
  }

  /**
   * Returns the transformation path of the ktr file. Replaces the variables for final value
   *
   * @param transMeta           metadata of the transformation
   * @param stepWithMappingMeta metada of a step with mapping (Simple Mapping step or Mapping step)
   * @return ktr filepath
   */
  public static String getTransformationPath( TransMeta transMeta, StepWithMappingMeta stepWithMappingMeta ) {
    String transformationPath;

    if ( stepWithMappingMeta.getFileName() != null ) {
      transformationPath = transMeta.environmentSubstitute( stepWithMappingMeta.getFileName() );
    } else {
      String transName = transMeta.environmentSubstitute( stepWithMappingMeta.getTransName() );
      String directoryPath = transMeta.environmentSubstitute( stepWithMappingMeta.getDirectoryPath() );
      transformationPath = directoryPath + File.separator + transName;
    }
    return transformationPath;
  }

  /**
   * Sets the repository where the code running in spark nodes can get sub-transformations metadata
   *
   * @param sparkEngineContext execution context to obtain the sub-transformation metadata
   * @param meta               step where there repository information will be set
   */
  public static void setTransformationRepository( SparkEngineContext sparkEngineContext, StepWithMappingMeta meta ) {
    TransformationRepository transformationRepository = new TransformationRepository();
    Map<String, Transformation> subTransMap =
      (Map<String, Transformation>) sparkEngineContext.getTransformation().getConfig().get( SUBTRANSFORMATION_KEY );
    subTransMap.forEach( transformationRepository::addTransformation );

    //set the repository at the transformation metadata
    meta.getParentStepMeta().getParentTransMeta().setRepository( transformationRepository );
    //in the step meta let's specify how to get the transformation metadata
    meta.setSpecificationMethod( ObjectLocationSpecificationMethod.REPOSITORY_BY_REFERENCE );
    meta
      .setTransObjectId( new StringObjectId(
        MappingHelper.getTransformationPath( meta.getParentStepMeta().getParentTransMeta(), meta ) ) );
  }

  /**
   * Returns the mapping step metadata with all the mapping information retrieved from the sub-transformation
   *
   * @param sparkContext           execution spark context, used to send error messages
   * @param operationUUID          operation/step name
   * @param transformation         transformation being executed that has at least one step with mapping
   * @param stepMeta               mapping step metadata
   * @param inheritingAllVariables true in case of the sub-transformation inheriting the parent variables. False
   *                               otherwise
   * @return returns the mapping step metadata with all the mapping information retrieved from the sub-transformation
   */
  public static StepMeta loadMappingTransMeta( JavaSparkContext sparkContext, String operationUUID,
                                               Transformation transformation, StepMeta stepMeta,
                                               boolean inheritingAllVariables ) {
    StepMeta mappingStepMeta = null;
    try {
      TransMeta mappingTransMeta = MetaHelper.getTransMeta( transformation, null );
      if ( mappingTransMeta != null ) {
        StepWithMappingMeta.replaceVariableValues( mappingTransMeta, stepMeta.getParentTransMeta() );
        if ( inheritingAllVariables ) {
          StepWithMappingMeta.addMissingVariables( mappingTransMeta, stepMeta.getParentTransMeta() );
        }
        mappingStepMeta = mappingTransMeta.findStep( stepMeta.getName() );
      }
      if ( mappingTransMeta == null || mappingStepMeta == null ) {
        OperationErrorEvent
          .sendEvent( sparkContext, operationUUID, BaseMessages.getString( PKG, MSG_NO_MAPPING_SPECIFIED ) );
      }
    } catch ( Exception e ) {
      OperationErrorEvent
        .sendEvent( sparkContext, operationUUID, BaseMessages.getString( PKG, MSG_UNABLE_LOAD_MAPPING_TRANSF ) );
    }
    return mappingStepMeta;
  }

  /**
   * Injects the row metadata from parent transformation in the sub-transformation mapping input step
   *
   * @param stepMeta             mapping step metadata in parent transformation
   * @param mappingInputStepMeta mapping input step where the row metadata should be injected
   * @param inputMapping         mapping between the parent transformation and the mapping input step in the
   *                             sub-transformation
   */
  public static void injectDataStructureInSubTransformation( StepMeta stepMeta, StepMeta mappingInputStepMeta,
                                                             RowMetaInterface parentRowMeta,
                                                             Map<String, String> inputMapping ) {
    MappingInputMeta mappingInputMeta = MetaHelper.getTypedStepMeta( mappingInputStepMeta, MappingInputMeta.class );

    MappingInputMeta newMappingInputMetaToInject = new MappingInputMeta();
    List<ValueMetaInterface> rowList = parentRowMeta.getValueMetaList();
    if ( rowList != null ) {
      ArrayList<String> fieldName = new ArrayList<>();
      ArrayList<Integer> fieldType = new ArrayList<>();
      ArrayList<Integer> fieldLength = new ArrayList<>();
      ArrayList<Integer> fieldPrecision = new ArrayList<>();
      for ( ValueMetaInterface row : rowList ) {
        if ( inputMapping.containsKey( row.getName() ) ) {
          //row that is going to be map to column in the mapping input step
          int pos = MappingHelper.getPos( mappingInputMeta.getFieldName(), inputMapping.get( row.getName() ) );
          if ( pos > -1 ) {
            fieldName.add( mappingInputMeta.getFieldName()[ pos ] );
            fieldType.add( mappingInputMeta.getFieldType()[ pos ] );
            fieldLength.add( mappingInputMeta.getFieldLength()[ pos ] );
            fieldPrecision.add( mappingInputMeta.getFieldPrecision()[ pos ] );
          }
        } else {
          fieldName.add( row.getName() );
          fieldType.add( row.getType() );
          fieldLength.add( row.getLength() );
          fieldPrecision.add( row.getPrecision() );
        }
      }
      newMappingInputMetaToInject.setFieldName( fieldName.stream().toArray( String[]::new ) );
      newMappingInputMetaToInject.setFieldType( fieldType.stream().mapToInt( i -> i ).toArray() );
      newMappingInputMetaToInject.setFieldLength( fieldLength.stream().mapToInt( i -> i ).toArray() );
      newMappingInputMetaToInject.setFieldPrecision( fieldPrecision.stream().mapToInt( i -> i ).toArray() );
      mappingInputStepMeta.setStepMetaInterface( newMappingInputMetaToInject );
    }
  }

  /**
   * Executes the sub-transformation
   *
   * @param sparkEngineContext parent spark engine context
   * @param sparkContext       spark context
   * @param operationUUID      parent transformation mapping step being executed
   * @param inputs             input RDD
   * @param subscriber         parent subscriber
   * @param transformation     sub-transformation to be executed
   * @param mappings           mapping to be applied in the sub-transformation
   * @return output hash map with output rdds and the respective steps name
   */
  public static Map<String, Dataset<Row>> execute( SparkEngineContext sparkEngineContext,
                                                   JavaSparkContext sparkContext,
                                                   String operationUUID,
                                                   Map<String, Dataset<Row>> inputs,
                                                   Subscriber subscriber,
                                                   Transformation transformation,
                                                   Map<String, Map<String, String>> mappings ) {
    try {
      SparkEngineContext subTransContext = sparkEngineContext.createSubTransContext( transformation );
      subTransContext.addMapping( mappings );
      // should we do the parameters replace stuff also performed on TransExecutor.genParamMapping() ?
      Map<String, Object> env = sparkEngineContext.getEnvironment();
      if ( !env.isEmpty() ) {
        subTransContext.setEnvironment( env );
      }

      // set the inputs rdd to the respective mapping input step
      inputs.keySet().forEach( k -> subTransContext.addInitialDataset( k, inputs.get( k ) ) );
      subscriber.initializeContext( subTransContext, subTransContext.getTransformation() );
      // Materialize the Sub Transformation
      subTransContext.execute().get();
      // Forces a collect on the subtrans as a resulting RDD
      Map<String, Dataset<Row>> mappingOutDatasets = subTransContext.getFinalDatasets();
      if ( mappingOutDatasets != null && !mappingOutDatasets.isEmpty() ) {
        Iterator<String> iterator = mappingOutDatasets.keySet().iterator();
        String key;
        while ( iterator.hasNext() ) {
          key = iterator.next();
          Dataset<Row> outputDataset = mappingOutDatasets.get( key );
          ExpressionEncoder<Row> encoder = ExpressionEncoder.apply( outputDataset.schema() );
          mappingOutDatasets.put(
            key,
            SparkSession.builder().getOrCreate().createDataset( outputDataset.collectAsList(), encoder ) );
        }
      }
      return mappingOutDatasets;
    } catch ( Exception e ) {
      OperationErrorEvent.sendEvent( sparkContext, operationUUID, e );
      return null;
    }
  }

  /**
   * Returns hashmap with the mapping associated with the mapping IO definition
   *
   * @param mappingDefinition mapping IO definition
   * @return hashmap with the mapping associated with the mapping IO definition
   */
  public static Map<String, String> getMappings( MappingIODefinition mappingDefinition ) {
    Map<String, String> map = new HashMap<>();
    for ( MappingValueRename valueRename : mappingDefinition.getValueRenames() ) {
      map.put( valueRename.getSourceValueName(), valueRename.getTargetValueName() );
    }
    return map;
  }

  /**
   * Returns a transMeta for the sub-transformation.
   *
   * @param engineContext       spark engine context
   * @param transMeta           sub-transformation metadata
   * @param stepWithMappingMeta mapping step in the parent transformation
   * @return transMeta for the sub-transformation
   */
  public static TransMeta buildSubTransMeta( SparkEngineContext engineContext, TransMeta transMeta,
                                             StepWithMappingMeta stepWithMappingMeta ) {
    String transformationPath = getTransformationPath( transMeta, stepWithMappingMeta );

    Map<String, Transformation> subTransMap =
      (Map<String, Transformation>) engineContext.getTransformation().getConfig().get( SUBTRANSFORMATION_KEY );

    TransMeta toRet = MetaHelper.getTransMeta( subTransMap.get( transformationPath ), null );
    if ( toRet != null ) {
      toRet.initializeVariablesFrom( transMeta );
    }
    return toRet;
  }

  /**
   * Validates the mapping information
   *
   * @param sparkContext   spark context to send the error messagees
   * @param mappingInputs  input mapping
   * @param mappingOutputs output mapping
   * @param operationUUID  mapping step in the parent transformation
   * @param simpleMapping  true if step in the parent transformation is a SimpleMapping. False otherwise.
   * @return true if the mapping are valid. False otherwise.
   */
  public static boolean validateMappings( JavaSparkContext sparkContext, MappingInput[] mappingInputs,
                                          MappingOutput[] mappingOutputs, String operationUUID,
                                          boolean simpleMapping ) {
    if ( mappingInputs == null || mappingInputs.length == 0 ) {
      OperationErrorEvent
        .sendEvent( sparkContext, operationUUID, BaseMessages.getString( PKG, MSG_AT_LEAST_ONE_INPUT_MAPPING_NEED ) );
      return false;
    } else if ( simpleMapping && mappingInputs.length > 1 ) {
      OperationErrorEvent
        .sendEvent( sparkContext, operationUUID, BaseMessages.getString( PKG, MSG_AT_MOST_ONE_INPUT_MAPPING_NEED ) );
      return false;
    }
    if ( mappingOutputs == null || mappingOutputs.length == 0 ) {
      OperationErrorEvent
        .sendEvent( sparkContext, operationUUID, BaseMessages.getString( PKG, MSG_AT_LEAST_ONE_OUTPUT_MAPPING_NEED ) );
      return false;
    } else if ( simpleMapping && mappingOutputs.length > 1 ) {
      OperationErrorEvent
        .sendEvent( sparkContext, operationUUID, BaseMessages.getString( PKG, MSG_AT_MOST_ONE_OUTPUT_MAPPING_NEED ) );
      return false;
    }
    return true;
  }

  /**
   * Return the position on the field in the array
   *
   * @param fieldsName array of the fields name
   * @param lookName   name of the field to search
   * @return position on the field in the array
   */
  public static int getPos( String[] fieldsName, String lookName ) {
    if ( fieldsName == null || fieldsName.length == 0 ) {
      return -1;
    }
    for ( int i = 0; i < fieldsName.length; i++ ) {
      if ( fieldsName[ i ].equals( lookName ) ) {
        return i;
      }
    }
    return -1;
  }

  /**
   * Look for the name of Mapping Input Step or the Mapping Output step in the transmeta. This method is only valid for
   * transformation with one and only one step for the Mapping Input and for Mapping Output
   *
   * @param transMeta mtadata of the transformation
   * @param input     true if searching for the Mapping Input step. False in case of Mapping Output step.
   * @return the Mapping (IO) step name
   */
  public static String getMappingStepName( TransMeta transMeta, boolean input ) {
    String stepid = input ? STEP_ID_MAPPING_INPUT : STEP_ID_MAPPING_OUTPUT;
    if ( transMeta != null ) {
      for ( StepMeta stepMeta : transMeta.getSteps() ) {
        if ( stepid.equals( stepMeta.getStepID() ) ) {
          return stepMeta.getName();
        }
      }
    }
    return null;
  }
}
