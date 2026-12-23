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
import com.pentaho.di.engine.spark.impl.accumulators.CustomCollectionAccumulator;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.functions.WriteToLogFunction;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.util.AccumulatorV2;
import org.pentaho.di.core.exception.KettleStepException;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.writetolog.WriteToLogData;
import org.pentaho.di.trans.steps.writetolog.WriteToLogMeta;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

@DatasetTunable
@SparkOperationMapping( stepIds = { "WriteToLog" } )
public class WriteToLogOperation extends BaseSparkOperation {
  private static final long serialVersionUID = -1338536710354562890L;
  private static final Class<?> PKG = WriteToLogOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( WriteToLogOperation.class );

  // Message keys
  private static final String INITIALIZING_OPERATION = "WriteToLogOperation.InitializingOperation";
  private static final String OPERATION_UUID = "WriteToLogOperation.OperationUUID";
  private static final String INITIALIZATION_COMPLETED = "WriteToLogOperation.InitializationCompleted";
  private static final String STARTING_FIELD_VALIDATION = "WriteToLogOperation.StartingFieldValidation";
  private static final String ROW_METADATA_RETRIEVED = "WriteToLogOperation.RowMetadataRetrieved";
  private static final String VALIDATING_FIELDS = "WriteToLogOperation.ValidatingFields";
  private static final String FIELD_NOT_FOUND = "WriteToLogOperation.FieldNotFound";
  private static final String FIELD_VALIDATED_SUCCESSFULLY = "WriteToLogOperation.FieldValidatedSuccessfully";
  private static final String ALL_FIELDS_VALIDATED = "WriteToLogOperation.AllFieldsValidated";
  private static final String FIELD_VALIDATION_FAILED = "WriteToLogOperation.FieldValidationFailed";
  private static final String NO_FIELDS_SPECIFIED = "WriteToLogOperation.NoFieldsSpecified";
  private static final String KETTLE_STEP_EXCEPTION = "WriteToLogOperation.KettleStepException";

  private final transient JavaSparkContext sparkContext;
  private final transient StepMeta stepMeta;

  public WriteToLogOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                              JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OPERATION_UUID, operation.getId() ) );

    this.sparkContext = sparkContext;
    this.stepMeta = stepMeta;

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( WriteToLogOperation::new, WriteToLogFunction::new );
  }

  @Override public void apply( Subscriber subscriber ) {
    WriteToLogMeta writeToLogMeta = MetaHelper.getTypedStepMeta( stepMeta, WriteToLogMeta.class );
    Dataset<Row> emptyDataset = emptyDataset();

    /**
     * BACKLOG-24389
     * If no input RDD, do nothing and end successfully
     * this functionality mirrors what happens in the
     * Kettle Engine
     */
    if ( !subscriber.getDatasetInput().isPresent() ) {
      subscriber.setDatasetOutput( emptyDataset );
    } else {
      List<String> errorList = checkErrors( stepMeta, writeToLogMeta );
      if ( errorList != null && !errorList.isEmpty() ) {
        String errorMsg = errorList.stream().collect( Collectors.joining( "\n" ) );
        OperationErrorEvent.sendEvent( sparkContext, getUUID(), errorMsg );
        return;
      }

      Dataset<Row> input = subscriber.getDatasetInput().orElse( emptyDataset );
      Map<String, AccumulatorV2> accumulators = subscriber.getAccumulators();
      MetricsAccumulator metricsAccumulator = subscriber.getMetricsAccumulator();
      FunctionLogger operationLogger =
        new FunctionLogger( (CustomCollectionAccumulator) accumulators.get( SparkEngineContext.OP_LOGGING_ACCUM ) );
      StructType structType = input.schema();

      Dataset<Row> output =
        input.mapPartitions( new WriteToLogFunction( getUUID(), stepMeta, metricsAccumulator, operationLogger )
            .asRegisteredFunction( writeToLogMeta.getParentStepMeta().getStepID() ).toMapPartitionsFunction(),
          Encoders.row( structType )
        );

      subscriber.setDatasetOutput( output );
    }
  }

  private List<String> checkErrors( StepMeta stepMeta, WriteToLogMeta writeToLogMeta ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, STARTING_FIELD_VALIDATION ) );
    ArrayList<String> errorList = new ArrayList<>();

    try {
      WriteToLogData writeToLogData = (WriteToLogData) writeToLogMeta.getStepData();
      TransMeta transMeta = stepMeta.getParentTransMeta();
      RowMetaInterface rowMetaInterface = transMeta.getStepFields( stepMeta.getName() );
      LOG.logRowlevel( BaseMessages.getString( PKG, ROW_METADATA_RETRIEVED, stepMeta.getName() ) );

      if ( writeToLogMeta.getFieldName() != null && writeToLogMeta.getFieldName().length > 0 ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, VALIDATING_FIELDS, writeToLogMeta.getFieldName().length ) );
        writeToLogData.fieldnrs = new int[ writeToLogMeta.getFieldName().length ];

        for ( int i = 0; i < writeToLogMeta.getFieldName().length; i++ ) {
          String fieldName = writeToLogMeta.getFieldName()[ i ];
          if ( rowMetaInterface.indexOfValue( fieldName ) < 0 ) {
            String errorMsg = BaseMessages.getString( PKG, "WriteToLog.Log.CanNotFindField", fieldName );
            LOG.logError( BaseMessages.getString( PKG, FIELD_NOT_FOUND, fieldName ) );
            errorList.add( errorMsg );
          } else {
            LOG.logRowlevel( BaseMessages.getString( PKG, FIELD_VALIDATED_SUCCESSFULLY, fieldName ) );
          }
        }

        if ( errorList.isEmpty() ) {
          LOG.logDebug( BaseMessages.getString( PKG, ALL_FIELDS_VALIDATED, writeToLogMeta.getFieldName().length ) );
        } else {
          LOG.logError( BaseMessages.getString( PKG, FIELD_VALIDATION_FAILED, errorList.size() ) );
        }
      } else {
        LOG.logRowlevel( BaseMessages.getString( PKG, NO_FIELDS_SPECIFIED ) );
      }
    } catch ( KettleStepException e ) {
      LOG.logError( BaseMessages.getString( PKG, KETTLE_STEP_EXCEPTION, e.getMessage() ), e );
      errorList.add( e.getMessage() );
    }

    return errorList;
  }

  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }
}
