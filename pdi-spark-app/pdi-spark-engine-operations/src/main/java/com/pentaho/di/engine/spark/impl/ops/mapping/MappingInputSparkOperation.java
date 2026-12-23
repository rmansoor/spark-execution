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
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.functions.MappingFunction;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.mappinginput.MappingInputMeta;

import java.util.Map;
import java.util.Optional;

import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;

/**
 * Spark Native Operation for the Mapping Input step
 * <p>
 * This step acts as a place-holder in a Mapping transformation a.k.a. sub-transformation.
 * It describes the places (0 or more) in the mapping where input is expected to occur.
 * <p>
 * You can think of this as a special input step that receives data from its parent transformation.
 * <p>
 * Created by fcamara on 6/21/18.
 */
@DatasetTunable
@SparkOperationMapping( stepIds = { "MappingInput" } )
public class MappingInputSparkOperation extends BaseSparkOperation {
  private static final long serialVersionUID = 5896692709275742153L;
  private static final Class<?> PKG = MappingInputSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( MappingInputSparkOperation.class );

  // Message keys
  private static final String INITIALIZING_OPERATION = "MappingInputSparkOperation.InitializingOperation";
  private static final String MAPPING_INPUT_CONFIGURATION = "MappingInputSparkOperation.MappingInputConfiguration";
  private static final String STEP_NAME = "MappingInputSparkOperation.StepName";
  private static final String STEP_ID = "MappingInputSparkOperation.StepID";
  private static final String INITIALIZATION_COMPLETED = "MappingInputSparkOperation.InitializationCompleted";
  private static final String APPLYING_OPERATION = "MappingInputSparkOperation.ApplyingOperation";
  private static final String METRICS_ACCUMULATOR_OBTAINED = "MappingInputSparkOperation.MetricsAccumulatorObtained";
  private static final String CREATING_STRUCT_TYPE = "MappingInputSparkOperation.CreatingStructType";
  private static final String STRUCT_TYPE_CREATED = "MappingInputSparkOperation.StructTypeCreated";
  private static final String RETRIEVING_INITIAL_DATASET = "MappingInputSparkOperation.RetrievingInitialDataset";
  private static final String INITIAL_DATASET_RETRIEVED = "MappingInputSparkOperation.InitialDatasetRetrieved";
  private static final String RETRIEVING_INPUT_FIELD_MAPPING = "MappingInputSparkOperation.RetrievingInputFieldMapping";
  private static final String INPUT_MAPPING_RETRIEVED = "MappingInputSparkOperation.InputMappingRetrieved";
  private static final String FIELD_MAPPINGS = "MappingInputSparkOperation.FieldMappings";
  private static final String FIELD_MAPPING = "MappingInputSparkOperation.FieldMapping";
  private static final String CREATING_MAPPING_FUNCTION = "MappingInputSparkOperation.CreatingMappingFunction";
  private static final String APPLYING_MAPPING_TRANSFORMATION = "MappingInputSparkOperation.ApplyingMappingTransformation";
  private static final String MAPPING_TRANSFORMATION_APPLIED = "MappingInputSparkOperation.MappingTransformationApplied";
  private static final String OUTPUT_DATASET_HAS_FIELDS = "MappingInputSparkOperation.OutputDatasetHasFields";
  private static final String SETTING_OUTPUT_DATASET = "MappingInputSparkOperation.SettingOutputDataset";
  private static final String OPERATION_COMPLETED = "MappingInputSparkOperation.OperationCompleted";

  private final transient StepMeta stepMeta;
  private final transient SparkEngineContext sparkEngineContext;

  @SuppressWarnings( "unused" )
  public MappingInputSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                     JavaSparkContext sparkContext,
                                     ExecutionContext executionContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    this.stepMeta = stepMeta;
    this.sparkEngineContext = (SparkEngineContext) executionContext;

    LOG.logRowlevel( BaseMessages.getString( PKG, MAPPING_INPUT_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, STEP_NAME, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, STEP_ID, stepMeta.getStepID() ) );

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  /**
   * Factory Method invoked by Blueprint
   *
   * @return SparkOperationFactory
   */
  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( MappingInputSparkOperation::new, MappingFunction::new );
  }

  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  @Override public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_OPERATION, getId() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, STEP_NAME, stepMeta.getName() ) );

    MetricsAccumulator metricsAccumulator = subscriber.getMetricsAccumulator();
    LOG.logRowlevel( BaseMessages.getString( PKG, METRICS_ACCUMULATOR_OBTAINED ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_STRUCT_TYPE ) );
    StructType structType = structTypeFromStepMeta( stepMeta, MappingInputMeta.class );
    LOG.logRowlevel( BaseMessages.getString( PKG, STRUCT_TYPE_CREATED, structType.fields().length ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, RETRIEVING_INITIAL_DATASET, stepMeta.getName() ) );
    Dataset<Row> input = sparkEngineContext.getInitialDataset( stepMeta.getName() ).orElseGet( this::emptyDataset );
    LOG.logDebug( BaseMessages.getString( PKG, INITIAL_DATASET_RETRIEVED ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, RETRIEVING_INPUT_FIELD_MAPPING, stepMeta.getName() ) );
    Map<String, String> inputMapping = sparkEngineContext.getMapping( stepMeta.getName() );
    LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_MAPPING_RETRIEVED, inputMapping != null ? inputMapping.size() : 0 ) );

    if ( inputMapping != null && !inputMapping.isEmpty() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, FIELD_MAPPINGS ) );
      inputMapping.forEach( ( key, value ) -> LOG.logRowlevel( BaseMessages.getString( PKG, FIELD_MAPPING, key, value ) ) );
    }

    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_MAPPING_FUNCTION ) );
    MappingFunction mappingFunction = new MappingFunction( operationUUID, stepMeta, metricsAccumulator, inputMapping );

    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_MAPPING_TRANSFORMATION ) );
    Dataset<Row> mappedInput = input
      .mapPartitions(
        mappingFunction.asMapPartitionsFunction( stepMeta.getStepID() ),
        Encoders.row( structType ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, MAPPING_TRANSFORMATION_APPLIED ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OUTPUT_DATASET_HAS_FIELDS, mappedInput.schema().fields().length ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, SETTING_OUTPUT_DATASET ) );
    subscriber.setDatasetOutput( mappedInput );
    LOG.logDebug( BaseMessages.getString( PKG, OPERATION_COMPLETED, getId() ) );
  }
}
