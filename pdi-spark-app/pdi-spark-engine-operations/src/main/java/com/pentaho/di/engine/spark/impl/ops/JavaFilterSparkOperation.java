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
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.exception.SparkOperationException;
import com.pentaho.di.engine.spark.impl.functions.JavaFilterFunction;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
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
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.step.errorhandling.StreamInterface;
import org.pentaho.di.trans.steps.javafilter.JavaFilterMeta;

import java.util.List;
import java.util.Optional;

@DatasetTunable
@SparkOperationMapping( stepIds = { "JavaFilter" } )
public class JavaFilterSparkOperation extends BaseSparkOperation {
  private static final Class<?> PKG = JavaFilterSparkOperation.class;

  // Message keys
  private static final String INITIALIZING_OPERATION = "JavaFilterSparkOperation.InitializingOperation";
  private static final String OPERATION_UUID = "JavaFilterSparkOperation.OperationUUID";
  private static final String STARTING_APPLY = "JavaFilterSparkOperation.StartingApply";
  private static final String CREATED_STRUCT_TYPE = "JavaFilterSparkOperation.CreatedStructType";
  private static final String INPUT_DATASET_OBTAINED = "JavaFilterSparkOperation.InputDatasetObtained";
  private static final String TRUE_STEP_CONFIG = "JavaFilterSparkOperation.TrueStepConfiguration";
  private static final String FALSE_STEP_CONFIG = "JavaFilterSparkOperation.FalseStepConfiguration";
  private static final String CREATING_TRUE_DATASET = "JavaFilterSparkOperation.CreatingTrueDataset";
  private static final String ADDING_TRUE_DATASET = "JavaFilterSparkOperation.AddingTrueDataset";
  private static final String TRUE_PATH_ADDED = "JavaFilterSparkOperation.TruePathAdded";
  private static final String SKIPPING_TRUE_PATH = "JavaFilterSparkOperation.SkippingTruePath";
  private static final String CREATING_FALSE_DATASET = "JavaFilterSparkOperation.CreatingFalseDataset";
  private static final String ADDING_FALSE_DATASET = "JavaFilterSparkOperation.AddingFalseDataset";
  private static final String FALSE_PATH_ADDED = "JavaFilterSparkOperation.FalsePathAdded";
  private static final String SKIPPING_FALSE_PATH = "JavaFilterSparkOperation.SkippingFalsePath";
  private static final String APPLY_COMPLETED = "JavaFilterSparkOperation.ApplyCompleted";
  private static final String SPARK_OPERATION_EXCEPTION = "JavaFilterSparkOperation.SparkOperationException";
  private static final String UNEXPECTED_ERROR = "JavaFilterSparkOperation.UnexpectedError";
  private static final String TRUE_PATH_NOT_FOUND = "JavaFilterSparkOperation.TruePathNotFound";
  private static final String FALSE_PATH_NOT_FOUND = "JavaFilterSparkOperation.FalsePathNotFound";
  private static final String UNEXPECTED_ERROR_MESSAGE = "JavaFilterSparkOperation.UnexpectedErrorMessage";
  private static final String NONE = "JavaFilterSparkOperation.None";

  private final transient TransMeta transMeta;
  private final transient JavaFilterMeta filterMeta;
  private static final LogChannelInterface LOG = new LogChannel( JavaFilterSparkOperation.class );

  public JavaFilterSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                   JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    super( operation );
    transMeta = stepMeta.getParentTransMeta();
    filterMeta = MetaHelper.getTypedStepMeta( stepMeta, JavaFilterMeta.class );

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OPERATION_UUID, getUUID() ) );
  }

  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( JavaFilterSparkOperation::new, JavaFilterFunction::new );
  }

  @Override
  public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_APPLY, getId() ) );

    try {
      StructType structType = new StructTypeMapper( MetaHelper.getRowMeta( transMeta, operation.getId() ) ).schema();
      LOG.logRowlevel( BaseMessages.getString( PKG, CREATED_STRUCT_TYPE, structType.fields().length ) );

      Dataset<Row> input = subscriber.getDatasetInput()
        .orElseGet( () -> spark().emptyDataset( Encoders.row( structType ) ) );
      LOG.logDebug( BaseMessages.getString( PKG, INPUT_DATASET_OBTAINED ) );

      List<StreamInterface> targetStreams = filterMeta.getStepIOMeta().getTargetStreams();
      StepMeta trueStepMeta = targetStreams.get( 0 ).getStepMeta();
      StepMeta falseStepMeta = targetStreams.get( 1 ).getStepMeta();

      LOG.logRowlevel( BaseMessages.getString( PKG, TRUE_STEP_CONFIG,
        ( trueStepMeta != null ? trueStepMeta.getName() : BaseMessages.getString( PKG, NONE ) ) ) );
      LOG.logRowlevel( BaseMessages.getString( PKG, FALSE_STEP_CONFIG,
        ( falseStepMeta != null ? falseStepMeta.getName() : BaseMessages.getString( PKG, NONE ) ) ) );

      // Define possible outputs
      StepMeta stepMeta = filterMeta.getParentStepMeta();

      if ( trueStepMeta != null ) {
        LOG.logDebug( BaseMessages.getString( PKG, CREATING_TRUE_DATASET ) );
        Dataset<Row> trueResult = input
          .filter( new JavaFilterFunction( operationUUID, stepMeta, true, subscriber.getMetricsAccumulator() )
            .asFilterFunction( stepMeta.getStepID() ) );
        Optional<SparkOperation> first = subscriber.getExpectedOutputs().stream()
          .filter( o -> o.getId().equals( trueStepMeta.getName() ) ).findFirst();
        SparkOperation trueOperation = first
          .orElseThrow( () -> new SparkOperationException(
            BaseMessages.getString( PKG, TRUE_PATH_NOT_FOUND, trueStepMeta.getName() ) ) );
        LOG.logRowlevel( BaseMessages.getString( PKG, ADDING_TRUE_DATASET, trueOperation.getUUID() ) );
        subscriber.addDatasetOutput( trueOperation, trueResult );
        LOG.logDebug( BaseMessages.getString( PKG, TRUE_PATH_ADDED ) );
      } else {
        LOG.logRowlevel( BaseMessages.getString( PKG, SKIPPING_TRUE_PATH ) );
      }

      if ( falseStepMeta != null ) {
        LOG.logDebug( BaseMessages.getString( PKG, CREATING_FALSE_DATASET ) );
        Dataset<Row> falseResult = input
          .filter( new JavaFilterFunction( operationUUID, stepMeta, false, MetricsAccumulator.empty() )
            .asFilterFunction( stepMeta.getStepID() ) );
        Optional<SparkOperation> first = subscriber.getExpectedOutputs().stream()
          .filter( o -> o.getId().equals( falseStepMeta.getName() ) ).findFirst();
        SparkOperation falseOperation = first
          .orElseThrow( () -> new SparkOperationException(
            BaseMessages.getString( PKG, FALSE_PATH_NOT_FOUND, falseStepMeta.getName() ) ) );
        LOG.logRowlevel( BaseMessages.getString( PKG, ADDING_FALSE_DATASET, falseOperation.getUUID() ) );
        subscriber.addDatasetOutput( falseOperation, falseResult );
        LOG.logDebug( BaseMessages.getString( PKG, FALSE_PATH_ADDED ) );
      } else {
        LOG.logRowlevel( BaseMessages.getString( PKG, SKIPPING_FALSE_PATH ) );
      }

      LOG.logDebug( BaseMessages.getString( PKG, APPLY_COMPLETED, getId() ) );
    } catch ( SparkOperationException e ) {
      // Used to let the true and false path exception to pass through
      LOG.logError( BaseMessages.getString( PKG, SPARK_OPERATION_EXCEPTION, e.getMessage() ), e );
      throw e;
    } catch ( Exception e ) {
      LOG.logError( BaseMessages.getString( PKG, UNEXPECTED_ERROR, e.getMessage() ), e );
      throw new SparkOperationException( BaseMessages.getString( PKG, UNEXPECTED_ERROR_MESSAGE ), e );
    }

  }

}

