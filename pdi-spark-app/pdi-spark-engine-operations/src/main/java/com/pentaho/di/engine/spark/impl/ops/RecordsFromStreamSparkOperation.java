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
import com.pentaho.di.engine.spark.impl.functions.RowMappingFunction;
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
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.recordsfromstream.RecordsFromStreamMeta;

import java.util.Optional;

@DatasetTunable
@SparkOperationMapping( stepIds = { "RecordsFromStream" } )
public class RecordsFromStreamSparkOperation extends BaseSparkOperation {
  private static final Class<?> PKG = RecordsFromStreamSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( RecordsFromStreamSparkOperation.class );

  // Message keys
  private static final String INITIALIZING_WITH_CONTEXT = "RecordsFromStreamSparkOperation.InitializingWithContext";
  private static final String EXECUTION_CONTEXT_CONFIGURED = "RecordsFromStreamSparkOperation.ExecutionContextConfigured";
  private static final String INITIALIZING_OPERATION = "RecordsFromStreamSparkOperation.InitializingOperation";
  private static final String TRANSMETA_CONFIGURED = "RecordsFromStreamSparkOperation.TransMetaConfigured";
  private static final String META_RETRIEVED = "RecordsFromStreamSparkOperation.MetaRetrieved";
  private static final String INITIALIZATION_COMPLETED = "RecordsFromStreamSparkOperation.InitializationCompleted";
  private static final String APPLYING_OPERATION = "RecordsFromStreamSparkOperation.ApplyingOperation";
  private static final String INITIAL_DATASET_FOUND = "RecordsFromStreamSparkOperation.InitialDatasetFound";
  private static final String PREPARING_DATASET = "RecordsFromStreamSparkOperation.PreparingDataset";
  private static final String DATASET_PREPARATION_COMPLETED = "RecordsFromStreamSparkOperation.DatasetPreparationCompleted";
  private static final String CREATING_STRUCT_TYPE = "RecordsFromStreamSparkOperation.CreatingStructType";
  private static final String ROW_MAPPING_APPLIED = "RecordsFromStreamSparkOperation.RowMappingApplied";
  private static final String OUTPUT_DATASET_SET = "RecordsFromStreamSparkOperation.OutputDatasetSet";
  private static final String NO_INITIAL_DATASET = "RecordsFromStreamSparkOperation.NoInitialDataset";
  private static final String APPLY_COMPLETED = "RecordsFromStreamSparkOperation.ApplyCompleted";

  private final transient TransMeta transMeta;
  private final transient RecordsFromStreamMeta consumerMeta;
  private transient SparkEngineContext executionContext;

  /**
   * Default Constructor
   * <p>
   * Called by reflection in {@link SparkOperationFactory}
   */
  @SuppressWarnings( "unused" )
  public RecordsFromStreamSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                          JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    this( operation, stepMeta, sparkContext );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_WITH_CONTEXT, operation.getId() ) );
    this.executionContext = (SparkEngineContext) executionContext;
    LOG.logRowlevel( BaseMessages.getString( PKG, EXECUTION_CONTEXT_CONFIGURED ) );
  }


  RecordsFromStreamSparkOperation( Operation operation, StepMeta stepMeta, JavaSparkContext sparkContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    transMeta = stepMeta.getParentTransMeta();
    LOG.logRowlevel( BaseMessages.getString( PKG, TRANSMETA_CONFIGURED, transMeta.getName() ) );

    consumerMeta = MetaHelper.getTypedStepMeta( stepMeta, RecordsFromStreamMeta.class );
    LOG.logRowlevel( BaseMessages.getString( PKG, META_RETRIEVED, stepMeta.getName() ) );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }


  @SuppressWarnings( "unused" ) public static SparkOperationFactory factory() {
    return new SparkOperationFactory( RecordsFromStreamSparkOperation::new, RowMappingFunction::new );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_OPERATION, getId() ) );

    executionContext.getInitialDataset().ifPresent( inputDataset -> {
      LOG.logDebug( BaseMessages.getString( PKG, INITIAL_DATASET_FOUND ) );
      LOG.logRowlevel( BaseMessages.getString( PKG, PREPARING_DATASET ) );

      Dataset<Row> tunedDataset = subscriber.prepareDataset( inputDataset );
      LOG.logRowlevel( BaseMessages.getString( PKG, DATASET_PREPARATION_COMPLETED ) );

      LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_STRUCT_TYPE ) );
      Dataset<Row> outputDataset = tunedDataset.mapPartitions(
        new RowMappingFunction( operationUUID, consumerMeta.getParentStepMeta(), subscriber.getMetricsAccumulator() )
          .asMapPartitionsFunction( consumerMeta.getParentStepMeta().getStepID() ),
        Encoders.row( new StructTypeMapper( MetaHelper.getRowMeta( transMeta, operation.getId() ) ).schema() )
      );

      LOG.logDebug( BaseMessages.getString( PKG, ROW_MAPPING_APPLIED ) );
      subscriber.setDatasetOutput( outputDataset );
      LOG.logRowlevel( BaseMessages.getString( PKG, OUTPUT_DATASET_SET ) );
    } );

    if ( !executionContext.getInitialDataset().isPresent() ) {
      LOG.logDebug( BaseMessages.getString( PKG, NO_INITIAL_DATASET, getId() ) );
    }

    LOG.logDebug( BaseMessages.getString( PKG, APPLY_COMPLETED, getId() ) );
  }

  @Override
  public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }
}
