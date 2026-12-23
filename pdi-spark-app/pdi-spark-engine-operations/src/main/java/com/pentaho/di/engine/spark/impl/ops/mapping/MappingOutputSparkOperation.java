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
import org.pentaho.di.trans.steps.mappingoutput.MappingOutputMeta;

import java.util.Map;
import java.util.Optional;

import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;

/**
 * Spark Native Operation for the Mapping Output step
 * <p>
 * It describes the places (0 or more) in the mapping where output is expected to occur.
 * <p>
 * You can think of it as a special output step that allows the parent transformation to receive data from a
 * sub-transformation.
 * <p>
 * Created by fcamara on 6/21/18.
 */
@DatasetTunable
@SparkOperationMapping( stepIds = { "MappingOutput" } )
public class MappingOutputSparkOperation extends BaseSparkOperation {

  private static final long serialVersionUID = -3568930604767118871L;
  private static final Class<?> PKG = MappingOutputSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( MappingOutputSparkOperation.class );

  // Message keys
  private static final String INITIALIZING_OPERATION = "MappingOutputSparkOperation.InitializingOperation";
  private static final String MAPPING_OUTPUT_CONFIGURATION = "MappingOutputSparkOperation.MappingOutputConfiguration";
  private static final String STEP_NAME = "MappingOutputSparkOperation.StepName";
  private static final String STEP_ID = "MappingOutputSparkOperation.StepID";
  private static final String INITIALIZATION_COMPLETED = "MappingOutputSparkOperation.InitializationCompleted";
  private static final String APPLYING_OPERATION = "MappingOutputSparkOperation.ApplyingOperation";
  private static final String METRICS_ACCUMULATOR_OBTAINED = "MappingOutputSparkOperation.MetricsAccumulatorObtained";
  private static final String CREATING_STRUCT_TYPE = "MappingOutputSparkOperation.CreatingStructType";
  private static final String STRUCT_TYPE_CREATED = "MappingOutputSparkOperation.StructTypeCreated";
  private static final String RETRIEVING_INPUT_DATASET = "MappingOutputSparkOperation.RetrievingInputDataset";
  private static final String INPUT_DATASET_RETRIEVED = "MappingOutputSparkOperation.InputDatasetRetrieved";
  private static final String RETRIEVING_OUTPUT_FIELD_MAPPING = "MappingOutputSparkOperation.RetrievingOutputFieldMapping";
  private static final String OUTPUT_MAPPING_RETRIEVED = "MappingOutputSparkOperation.OutputMappingRetrieved";
  private static final String FIELD_MAPPINGS = "MappingOutputSparkOperation.FieldMappings";
  private static final String FIELD_MAPPING = "MappingOutputSparkOperation.FieldMapping";
  private static final String CREATING_MAPPING_FUNCTION = "MappingOutputSparkOperation.CreatingMappingFunction";
  private static final String APPLYING_MAPPING_TRANSFORMATION = "MappingOutputSparkOperation.ApplyingMappingTransformation";
  private static final String MAPPING_TRANSFORMATION_APPLIED = "MappingOutputSparkOperation.MappingTransformationApplied";
  private static final String OUTPUT_DATASET_HAS_FIELDS = "MappingOutputSparkOperation.OutputDatasetHasFields";
  private static final String ADDING_FINAL_DATASET = "MappingOutputSparkOperation.AddingFinalDataset";
  private static final String FINAL_DATASET_ADDED = "MappingOutputSparkOperation.FinalDatasetAdded";
  private static final String SETTING_OUTPUT_DATASET = "MappingOutputSparkOperation.SettingOutputDataset";
  private static final String OPERATION_COMPLETED = "MappingOutputSparkOperation.OperationCompleted";

  private final transient StepMeta stepMeta;
  private final transient SparkEngineContext sparkEngineContext;

  @SuppressWarnings( "unused" )
  public MappingOutputSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                      JavaSparkContext sparkContext,
                                      ExecutionContext executionContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    this.stepMeta = stepMeta;
    this.sparkEngineContext = (SparkEngineContext) executionContext;

    LOG.logRowlevel( BaseMessages.getString( PKG, MAPPING_OUTPUT_CONFIGURATION ) );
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
    return new SparkOperationFactory( MappingOutputSparkOperation::new, MappingFunction::new );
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
    StructType structType = structTypeFromStepMeta( stepMeta, MappingOutputMeta.class );
    LOG.logRowlevel( BaseMessages.getString( PKG, STRUCT_TYPE_CREATED, structType.fields().length ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, RETRIEVING_INPUT_DATASET ) );
    Dataset<Row> input = subscriber.getDatasetInput().orElseGet( this::emptyDataset );
    LOG.logDebug( BaseMessages.getString( PKG, INPUT_DATASET_RETRIEVED ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, RETRIEVING_OUTPUT_FIELD_MAPPING, stepMeta.getName() ) );
    Map<String, String> ouputMapping = sparkEngineContext.getMapping( stepMeta.getName() );
    LOG.logRowlevel( BaseMessages.getString( PKG, OUTPUT_MAPPING_RETRIEVED, ouputMapping != null ? ouputMapping.size() : 0 ) );

    if ( ouputMapping != null && !ouputMapping.isEmpty() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, FIELD_MAPPINGS ) );
      ouputMapping.forEach( ( key, value ) -> LOG.logRowlevel( BaseMessages.getString( PKG, FIELD_MAPPING, key, value ) ) );
    }

    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_MAPPING_FUNCTION ) );
    MappingFunction mappingFunction = new MappingFunction( operationUUID, stepMeta, metricsAccumulator, ouputMapping );

    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_MAPPING_TRANSFORMATION ) );
    Dataset<Row> mappedOutput = input
      .mapPartitions(
        mappingFunction.asRegisteredFunction( stepMeta.getStepID() )
          .toMapPartitionsFunction(),
        Encoders.row( structType ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, MAPPING_TRANSFORMATION_APPLIED ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OUTPUT_DATASET_HAS_FIELDS, mappedOutput.schema().fields().length ) );

    LOG.logDebug( BaseMessages.getString( PKG, ADDING_FINAL_DATASET, stepMeta.getName() ) );
    sparkEngineContext.addFinalDataset( stepMeta.getName(), mappedOutput );
    LOG.logRowlevel( BaseMessages.getString( PKG, FINAL_DATASET_ADDED ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, SETTING_OUTPUT_DATASET ) );
    subscriber.setDatasetOutput( mappedOutput );
    LOG.logDebug( BaseMessages.getString( PKG, OPERATION_COMPLETED, getId() ) );
  }
}
