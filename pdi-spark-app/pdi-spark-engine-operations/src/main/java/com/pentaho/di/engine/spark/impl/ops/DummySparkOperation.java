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
import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.functions.DummyRowFunction;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.dummytrans.DummyTransMeta;

import java.util.Optional;

@DatasetTunable
@SparkOperationMapping( stepIds = { "Dummy" } )
public class DummySparkOperation extends BaseSparkOperation {
  private static final Class<?> PKG = DummySparkOperation.class;

  // Message keys
  private static final String INITIALIZING_STEP = "DummySparkOperation.InitializingStep";
  private static final String OPERATION_UUID = "DummySparkOperation.OperationUUID";
  private static final String STEP_ID = "DummySparkOperation.StepID";
  private static final String STARTING_APPLY = "DummySparkOperation.StartingApply";
  private static final String INPUT_DATASET_OBTAINED = "DummySparkOperation.InputDatasetObtained";
  private static final String INPUT_DATASET_EMPTY = "DummySparkOperation.InputDatasetEmpty";
  private static final String CREATING_FUNCTION = "DummySparkOperation.CreatingFunction";
  private static final String USING_STEP_ID = "DummySparkOperation.UsingStepID";
  private static final String PROCESSING_COMPLETED = "DummySparkOperation.ProcessingCompleted";
  private static final String SETTING_OUTPUT = "DummySparkOperation.SettingOutput";
  private static final String APPLY_COMPLETED = "DummySparkOperation.ApplyCompleted";
  private static final String RETURNING_LOGICAL_OPERATION = "DummySparkOperation.ReturningLogicalOperation";

  private transient StepMeta stepMeta;
  private transient DummyTransMeta dummyTransMeta;
  private JavaSparkContext javaSparkContext;
  // Logging
  private static final LogChannelInterface LOG = new LogChannel( DummySparkOperation.class );

  protected DummySparkOperation( Operation operation,
                                 @SuppressWarnings( "unused" ) Transformation transformation,
                                 StepMeta stepMeta,
                                 @SuppressWarnings( "unused" ) JavaSparkContext sparkContext,
                                 @SuppressWarnings( "unused" ) ExecutionContext executionContext ) {
    super( operation );
    this.stepMeta = stepMeta;
    this.dummyTransMeta = MetaHelper.getTypedStepMeta( stepMeta, DummyTransMeta.class );
    this.javaSparkContext = sparkContext;

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_STEP, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OPERATION_UUID, getUUID() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, STEP_ID, stepMeta.getStepID() ) );
  }

  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( DummySparkOperation::new, DummyRowFunction::new );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_APPLY, getUUID() ) );

    Dataset<Row> input = subscriber.getDatasetInput().orElse( emptyDataset() );
    LOG.logDebug( BaseMessages.getString( PKG, INPUT_DATASET_OBTAINED ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_DATASET_EMPTY, (input == emptyDataset()) ) );

    LOG.logDebug( BaseMessages.getString( PKG, CREATING_FUNCTION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, USING_STEP_ID, dummyTransMeta.getParentStepMeta().getStepID() ) );

    Dataset<Row> output = input.mapPartitions(
      new DummyRowFunction( operationUUID, subscriber.getMetricsAccumulator() )
        .asRegisteredFunction( dummyTransMeta.getParentStepMeta().getStepID() ).toMapPartitionsFunction(),
      Encoders.row(
        new StructTypeMapper( MetaHelper.getRowMeta( stepMeta.getParentTransMeta(), operation.getId() ) )
          .schema() ) );

    LOG.logDebug( BaseMessages.getString( PKG, PROCESSING_COMPLETED ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, SETTING_OUTPUT ) );

    subscriber.setDatasetOutput( output );

    LOG.logDebug( BaseMessages.getString( PKG, APPLY_COMPLETED ) );
  }

  @Override
  public Optional<Operation> getLogicalOperation() {
    LOG.logRowlevel( BaseMessages.getString( PKG, RETURNING_LOGICAL_OPERATION, operation.getId() ) );
    return Optional.of( operation );
  }
}

