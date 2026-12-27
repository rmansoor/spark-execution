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
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.rowstoresult.RowsToResultMeta;

import java.util.Optional;

/**
 * Spark Native Operation for RowsToResult
 * <p>
 * This operation serves as the end point of a Sub Transformation.  It will pass the metadata and final RDD back up to
 * the parent transformation.
 * <p>
 * Created by ccaspanello on 1/12/18.
 */
@DatasetTunable
@SparkOperationMapping( stepIds = { "RowsToResult" } )
public class RowsToResultSparkOperation extends BaseSparkOperation {

  private static final long serialVersionUID = 2219016759308906766L;
  private static final Class<?> PKG = RowsToResultSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( RowsToResultSparkOperation.class );

  // Message keys
  private static final String INITIALIZING_FOR_STEP = "RowsToResultSparkOperation.InitializingForStep";
  private static final String OPERATION_UUID = "RowsToResultSparkOperation.OperationUUID";
  private static final String TRANSFORMATION = "RowsToResultSparkOperation.Transformation";
  private static final String INITIALIZED_SUCCESSFULLY = "RowsToResultSparkOperation.InitializedSuccessfully";
  private static final String CREATING_OPERATION = "RowsToResultSparkOperation.CreatingOperation";
  private static final String PARENT_TRANSFORMATION = "RowsToResultSparkOperation.ParentTransformation";
  private static final String STEP_METADATA_TYPE = "RowsToResultSparkOperation.StepMetadataType";
  private static final String CREATING_FACTORY = "RowsToResultSparkOperation.CreatingFactory";
  private static final String APPLY_WITH_SUBSCRIBER = "RowsToResultSparkOperation.ApplyWithSubscriber";
  private static final String STARTING_APPLY = "RowsToResultSparkOperation.StartingApply";
  private static final String RETRIEVING_INPUT_DATASET = "RowsToResultSparkOperation.RetrievingInputDataset";
  private static final String NO_INPUT_DATASET = "RowsToResultSparkOperation.NoInputDataset";
  private static final String REQUIRES_INPUT_DATASET = "RowsToResultSparkOperation.RequiresInputDataset";
  private static final String INPUT_DATASET_RETRIEVED = "RowsToResultSparkOperation.InputDatasetRetrieved";
  private static final String PROCESSING_ROWS = "RowsToResultSparkOperation.ProcessingRows";
  private static final String SETTING_FINAL_DATASET = "RowsToResultSparkOperation.SettingFinalDataset";
  private static final String FINAL_DATASET_SET = "RowsToResultSparkOperation.FinalDatasetSet";
  private static final String SETTING_DATASET_OUTPUT = "RowsToResultSparkOperation.SettingDatasetOutput";
  private static final String DATASET_OUTPUT_SET = "RowsToResultSparkOperation.DatasetOutputSet";
  private static final String APPLY_COMPLETED_SUCCESSFULLY = "RowsToResultSparkOperation.ApplyCompletedSuccessfully";
  private static final String RESULT_CONTAINS_ROWS = "RowsToResultSparkOperation.ResultContainsRows";
  private static final String APPLY_FAILED = "RowsToResultSparkOperation.ApplyFailed";
  private static final String EXCEPTION_TYPE = "RowsToResultSparkOperation.ExceptionType";
  private static final String CAUSED_BY = "RowsToResultSparkOperation.CausedBy";

  private final TransMeta transMeta;
  private final JavaSparkContext sparkContext;

  private final RowsToResultMeta rowsToResultMeta;
  private Dataset<Row> output;
  private SparkEngineContext sparkEngineContext;

  /**
   * Default Constructor
   * <p>
   * Called by reflection in {@link SparkOperationFactory}
   */
  @SuppressWarnings( "unused" )
  public RowsToResultSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                     JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    this( operation, stepMeta, sparkContext );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_FOR_STEP, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OPERATION_UUID, operation.getId() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, TRANSFORMATION, transformation.getId() ) );
    this.sparkEngineContext = (SparkEngineContext) executionContext;
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZED_SUCCESSFULLY ) );
  }

  RowsToResultSparkOperation( Operation operation, StepMeta stepMeta, JavaSparkContext sparkContext ) {
    super( operation );
    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_OPERATION, operation.getId() ) );
    this.transMeta = stepMeta.getParentTransMeta();
    this.rowsToResultMeta = MetaHelper.getTypedStepMeta( stepMeta, RowsToResultMeta.class );
    this.sparkContext = sparkContext;
    LOG.logRowlevel( BaseMessages.getString( PKG, PARENT_TRANSFORMATION, transMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, STEP_METADATA_TYPE ) );
  }

  /**
   * Factory Method invoked by Blueprint
   *
   * @return SparkOperationFactory
   */
  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_FACTORY ) );
    return new SparkOperationFactory( RowsToResultSparkOperation::new );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, APPLY_WITH_SUBSCRIBER, subscriber ) );
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_APPLY, operation.getId() ) );
    long startTime = System.currentTimeMillis();

    try {
      LOG.logRowlevel( BaseMessages.getString( PKG, RETRIEVING_INPUT_DATASET ) );
      Optional<Dataset<Row>> inputDataset = subscriber.getDatasetInput();

      if ( !inputDataset.isPresent() ) {
        LOG.logError( BaseMessages.getString( PKG, NO_INPUT_DATASET ) );
        throw new IllegalStateException( BaseMessages.getString( PKG, REQUIRES_INPUT_DATASET ) );
      }

      output = inputDataset.get();
      LOG.logDebug( BaseMessages.getString( PKG, INPUT_DATASET_RETRIEVED ) );

      // Count rows for logging (this materializes the dataset): only when debug logging is on
      long rowCount = LOG.isDebug() ? output.count() : -1;
      if ( LOG.isDebug() ) {
        LOG.logDebug( BaseMessages.getString( PKG, PROCESSING_ROWS, rowCount ) );
      }

      LOG.logRowlevel( BaseMessages.getString( PKG, SETTING_FINAL_DATASET ) );
      sparkEngineContext.setFinalDataset( output );
      LOG.logDebug( BaseMessages.getString( PKG, FINAL_DATASET_SET ) );

      LOG.logRowlevel( BaseMessages.getString( PKG, SETTING_DATASET_OUTPUT ) );
      subscriber.setDatasetOutput( output );
      LOG.logDebug( BaseMessages.getString( PKG, DATASET_OUTPUT_SET ) );

      long duration = System.currentTimeMillis() - startTime;
      LOG.logDebug( BaseMessages.getString( PKG, APPLY_COMPLETED_SUCCESSFULLY, duration ) );
      if ( LOG.isDebug() ) {
        LOG.logDebug( BaseMessages.getString( PKG, RESULT_CONTAINS_ROWS, rowCount ) );
      }

    } catch ( Exception e ) {
      long duration = System.currentTimeMillis() - startTime;
      LOG.logError( BaseMessages.getString( PKG, APPLY_FAILED, duration, e.getMessage() ), e );
      LOG.logError( BaseMessages.getString( PKG, EXCEPTION_TYPE, e.getClass().getName() ) );
      if ( e.getCause() != null ) {
        LOG.logError( BaseMessages.getString( PKG, CAUSED_BY, e.getCause().getClass().getName(), e.getCause().getMessage() ) );
      }
      throw e;
    }
  }

  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }
}
