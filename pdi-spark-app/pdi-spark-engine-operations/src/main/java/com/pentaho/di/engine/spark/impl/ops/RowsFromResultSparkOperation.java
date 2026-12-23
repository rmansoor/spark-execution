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
import org.pentaho.di.trans.steps.rowsfromresult.RowsFromResultMeta;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;

/**
 * Spark Native Operation for RowsFromResult
 * <p>
 * This operation serves as the starting point of a Sub Transformation.  It will pass the metadata and initial RDD to
 * the next steps in the DAG.
 * <p>
 * Created by ccaspanello on 1/11/18.
 */
@DatasetTunable
@SparkOperationMapping( stepIds = { "RowsFromResult" } )
public class RowsFromResultSparkOperation extends BaseSparkOperation {

  private static final long serialVersionUID = -627080571013442922L;
  private static final Class<?> PKG = RowsFromResultSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( RowsFromResultSparkOperation.class );

  // Message keys
  private static final String INITIALIZING_WITH_CONTEXT = "RowsFromResultSparkOperation.InitializingWithContext";
  private static final String EXECUTION_CONTEXT_CONFIGURED = "RowsFromResultSparkOperation.ExecutionContextConfigured";
  private static final String INITIALIZING_OPERATION = "RowsFromResultSparkOperation.InitializingOperation";
  private static final String TRANSMETA_CONFIGURED = "RowsFromResultSparkOperation.TransMetaConfigured";
  private static final String META_RETRIEVED = "RowsFromResultSparkOperation.MetaRetrieved";
  private static final String SPARK_CONTEXT_CONFIGURED = "RowsFromResultSparkOperation.SparkContextConfigured";
  private static final String INITIALIZATION_COMPLETED = "RowsFromResultSparkOperation.InitializationCompleted";
  private static final String APPLYING_OPERATION = "RowsFromResultSparkOperation.ApplyingOperation";
  private static final String SUBSCRIBER = "RowsFromResultSparkOperation.Subscriber";
  private static final String INITIAL_DATASET_FOUND = "RowsFromResultSparkOperation.InitialDatasetFound";
  private static final String DATASET_PREPARATION_COMPLETED = "RowsFromResultSparkOperation.DatasetPreparationCompleted";
  private static final String NO_INITIAL_DATASET = "RowsFromResultSparkOperation.NoInitialDataset";
  private static final String APPLY_COMPLETED = "RowsFromResultSparkOperation.ApplyCompleted";

  private final TransMeta transMeta;
  private final JavaSparkContext sparkContext;
  private final RowsFromResultMeta rowsFromResultMeta;
  private SparkEngineContext executionContext;

  /**
   * Default Constructor
   * <p>
   * Called by reflection in {@link SparkOperationFactory}
   */
  @SuppressWarnings( "unused" )
  public RowsFromResultSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                       JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    this( operation, stepMeta, sparkContext );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_WITH_CONTEXT, operation.getId() ) );
    this.executionContext = (SparkEngineContext) executionContext;
    LOG.logRowlevel( BaseMessages.getString( PKG, EXECUTION_CONTEXT_CONFIGURED ) );
  }


  RowsFromResultSparkOperation( Operation operation, StepMeta stepMeta, JavaSparkContext sparkContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    this.transMeta = stepMeta.getParentTransMeta();
    LOG.logRowlevel( BaseMessages.getString( PKG, TRANSMETA_CONFIGURED, transMeta.getName() ) );

    this.rowsFromResultMeta = MetaHelper.getTypedStepMeta( stepMeta, RowsFromResultMeta.class );
    LOG.logRowlevel( BaseMessages.getString( PKG, META_RETRIEVED, stepMeta.getName() ) );

    this.sparkContext = sparkContext;
    LOG.logRowlevel( BaseMessages.getString( PKG, SPARK_CONTEXT_CONFIGURED ) );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }


  /**
   * Factory Method invoked by Blueprint
   *
   * @return SparkOperationFactory
   */
  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( RowsFromResultSparkOperation::new );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_OPERATION, getId() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, SUBSCRIBER, subscriber ) );

    // Apply tuning to dataset if it exists
    Dataset<Row> output;
    if ( executionContext.getInitialDataset().isPresent() ) {
      LOG.logDebug( BaseMessages.getString( PKG, INITIAL_DATASET_FOUND ) );
      output = executionContext.getInitialDataset().map( subscriber::prepareDataset ).orElse( this.emptyDataset() );
      LOG.logRowlevel( BaseMessages.getString( PKG, DATASET_PREPARATION_COMPLETED ) );
    } else {
      LOG.logDebug( BaseMessages.getString( PKG, NO_INITIAL_DATASET ) );
      output = this.emptyDataset();
    }

    // BACKLOG-20828: Metrics not populating. Review if we really want to do a map() here just for incrementing
    // metrics accumulators.
    subscriber.setDatasetOutput( output );
    LOG.logDebug( BaseMessages.getString( PKG, APPLY_COMPLETED, getId() ) );
  }


  @Override
  public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }
}
