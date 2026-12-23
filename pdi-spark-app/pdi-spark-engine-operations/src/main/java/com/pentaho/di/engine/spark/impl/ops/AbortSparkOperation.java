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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.pentaho.di.engine.spark.annotations.DatasetTunable;
import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.functions.AbortFunction;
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
import org.pentaho.di.engine.api.reporting.Status;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.step.StepMetaInterface;

import java.lang.reflect.InvocationTargetException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static com.google.common.base.Strings.isNullOrEmpty;

@DatasetTunable
@SparkOperationMapping( stepIds = { "Abort" } )
public class AbortSparkOperation extends BaseSparkOperation {
  private static final Class<?> PKG = AbortSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( AbortSparkOperation.class );
  //messages
  private static final String ROW_CAUSING_ABORT = "AbortSparkOperation.RowCausingAbort";
  private static final String ABORT_REACHED = "AbortSparkOperation.AbortReached";
  private static final String INITIALIZING_STEP = "AbortSparkOperation.InitializingStep";
  private static final String OPERATION_UUID = "AbortSparkOperation.OperationUUID";
  private static final String READING_METADATA = "AbortSparkOperation.ReadingMetadata";
  private static final String CONFIG_LOADED = "AbortSparkOperation.ConfigLoaded";
  private static final String ALWAYS_LOG_ROWS = "AbortSparkOperation.AlwaysLogRows";
  private static final String ROW_THRESHOLD = "AbortSparkOperation.RowThreshold";
  private static final String ABORT_WITH_ERROR = "AbortSparkOperation.AbortWithError";
  private static final String MESSAGE_STRING = "AbortSparkOperation.MessageString";
  private static final String ERROR_READING_METADATA = "AbortSparkOperation.ErrorReadingMetadata";
  private static final String INVOKE_METHOD_CALLED = "AbortSparkOperation.InvokeMethodCalled";
  private static final String STARTING_APPLY = "AbortSparkOperation.StartingApply";
  private static final String SUBMITTING_ASYNC_TASK = "AbortSparkOperation.SubmittingAsyncTask";
  private static final String ASYNC_TASK_SUBMITTED = "AbortSparkOperation.AsyncTaskSubmitted";
  private static final String STARTING_RETRIEVE_ROWS = "AbortSparkOperation.StartingRetrieveRows";
  private static final String CREATED_STRUCT_TYPE = "AbortSparkOperation.CreatedStructType";
  private static final String THRESHOLD_VALIDATION_PASSED = "AbortSparkOperation.ThresholdValidationPassed";
  private static final String MAPPING_TO_FUNCTION = "AbortSparkOperation.MappingToFunction";
  private static final String LOG_ROWS_ENABLED = "AbortSparkOperation.LogRowsEnabled";
  private static final String MAPPED_SUCCESSFULLY = "AbortSparkOperation.MappedSuccessfully";
  private static final String COLLECTING_ROWS = "AbortSparkOperation.CollectingRows";
  private static final String COLLECTED_ROWS = "AbortSparkOperation.CollectedRows";
  private static final String THRESHOLD_EXCEEDED = "AbortSparkOperation.ThresholdExceeded";
  private static final String ABORT_TRIGGERED = "AbortSparkOperation.AbortTriggered";
  private static final String ABORTING_WITH_ERROR = "AbortSparkOperation.AbortingWithError";
  private static final String STATUS_UPDATED_FAILED = "AbortSparkOperation.StatusUpdatedFailed";
  private static final String ABORTING_WITHOUT_ERROR = "AbortSparkOperation.AbortingWithoutError";
  private static final String TRANSFORMATION_STOPPED = "AbortSparkOperation.TransformationStopped";
  private static final String WITHIN_THRESHOLD = "AbortSparkOperation.WithinThreshold";
  private static final String RETURNING_DATASET = "AbortSparkOperation.ReturningDataset";

  private final JavaSparkContext sparkContext;
  private final SparkEngineContext executionContext;
  private final StepMeta stepMeta;
  private final boolean logRows;
  private final boolean abortWithError;
  private final int rowThreshold;
  private final String message;

  @VisibleForTesting AbortSparkOperation( Operation operation,
                                          @SuppressWarnings( "unused" ) Transformation transformation,
                                          StepMeta stepMeta,
                                          JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_STEP, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OPERATION_UUID, operation.getId() ) );

    this.sparkContext = sparkContext;
    this.executionContext = (SparkEngineContext) executionContext;
    this.stepMeta = stepMeta;

    // Read pentaho-kettle/plugins/core/impl/src/main/java/org/pentaho/di/trans/steps/abort/AbortMeta.java metadata
    // and store it.
    StepMetaInterface abortMetaObj = stepMeta.getStepMetaInterface();
    boolean logRows = false;
    boolean abortWithError = true;
    int rowThreshold = 0;
    String message = "IN ERROR Check Daemon Log.";
    try {
      LOG.logRowlevel( BaseMessages.getString( PKG, READING_METADATA ) );
      logRows = invokeMethod( abortMetaObj, "isAlwaysLogRows", null, Boolean.class );
      rowThreshold = invokeMethod( abortMetaObj, "getRowThreshold", null, Integer.class );
      abortWithError = invokeMethod( abortMetaObj, "isAbortWithError", null, Boolean.class );
      message = invokeMethod( abortMetaObj, "getMessage", null, String.class );

      LOG.logDebug( BaseMessages.getString( PKG, CONFIG_LOADED ) );
      LOG.logRowlevel( BaseMessages.getString( PKG, ALWAYS_LOG_ROWS, logRows ) );
      LOG.logRowlevel( BaseMessages.getString( PKG, ROW_THRESHOLD, rowThreshold ) );
      LOG.logRowlevel( BaseMessages.getString( PKG, ABORT_WITH_ERROR, abortWithError ) );
      LOG.logRowlevel( BaseMessages.getString( PKG, MESSAGE_STRING, message ) );
    } catch ( NullPointerException | NoSuchMethodException | IllegalAccessException | InvocationTargetException ex ) {
      // Rethrowing the exception here causes Spoon to hang. Instead write the stack trace to the Daemon log.
      LOG.logError( BaseMessages.getString( PKG, ERROR_READING_METADATA, ex.getMessage() ), ex );
      ex.printStackTrace( System.err );
    } finally {
      // We have to do this because they are final data members.
      this.logRows = logRows;
      this.abortWithError = abortWithError;
      this.rowThreshold = rowThreshold;
      this.message = message;
    }
  }

  /**
   * invokeMethod is a helper method for reading metadata from jar on the classpath but is not visible because it
   * not exported as
   * a feature bundle in osgi.
   *
   * @param clsObj          - Instance of the meta class interface.
   * @param methodName      - The name of the public method returning the meta value we are interested in.
   * @param inputParameters - Object array of the parameters required by the methodName. In case of no parameters
   *                        pass in null.
   * @param clazz           - Class object of the return type must not be Primitive object and must be convert-able
   *                        to T.
   * @return T              - Return type must be able to instantiate the object return by the type.
   * @throws NoSuchMethodException
   * @throws InvocationTargetException
   * @throws IllegalAccessException
   * @throws NullPointerException
   */
  private static <T> T invokeMethod( Object clsObj, String methodName, Object[] inputParameters, Class<T> clazz )
    throws NoSuchMethodException, InvocationTargetException, IllegalAccessException, NullPointerException {
    LOG.logRowlevel( BaseMessages.getString( PKG, INVOKE_METHOD_CALLED, methodName ) );
    Class cls = clsObj.getClass();
    java.lang.reflect.Method method = cls.getMethod( methodName );
    Object obj = method.invoke( clsObj, inputParameters );
    T result = null;
    if ( obj != null ) {
      if ( clazz != obj.getClass() ) {
        // Try using valueOf method to do the conversion.
        Object[] params = new Object[ 1 ];
        params[ 0 ] = obj;
        method = clazz.getMethod( "valueOf", obj.getClass() );
        obj = method.invoke( clazz, params );
        result = clazz.cast( obj );
      } else {
        result = clazz.cast( obj );
      }
    }
    return result;
  }

  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( AbortSparkOperation::new, AbortFunction::new );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_APPLY, operation.getId() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, SUBMITTING_ASYNC_TASK ) );
    subscriber
      .setDatasetOutput(
        CompletableFuture.supplyAsync( () -> retrieveAbortRows( subscriber ),
          subscriber::registerDriverAction ) );
    LOG.logDebug( BaseMessages.getString( PKG, ASYNC_TASK_SUBMITTED ) );
  }

  @Override
  public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  private Dataset<Row> retrieveAbortRows( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_RETRIEVE_ROWS, operation.getId() ) );

    StructType structType =
      new StructTypeMapper( MetaHelper.getRowMeta( stepMeta.getParentTransMeta(), operation.getId() ) ).schema();
    LOG.logRowlevel( BaseMessages.getString( PKG, CREATED_STRUCT_TYPE, structType.fields().length ) );

    Preconditions.checkArgument( rowThreshold >= 0 );
    LOG.logRowlevel( BaseMessages.getString( PKG, THRESHOLD_VALIDATION_PASSED, rowThreshold ) );
    MetricsAccumulator metricsAccumulator = subscriber.getMetricsAccumulator();

    // map input to the AbortFunction, which will increment counters and
    // conditionally log the abort rows back to PDI
    LOG.logDebug( BaseMessages.getString( PKG, MAPPING_TO_FUNCTION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, LOG_ROWS_ENABLED, logRows ) );
    Dataset<Row> output = subscriber
      .getDatasetInput()
      .orElseGet( this::emptyDataset )
      .map(
        new AbortFunction( operationUUID, stepMeta, subscriber, logRows ).asRegisteredFunction( stepMeta.getStepID() )
          .toMap(),
        Encoders.row( structType ) );
    LOG.logDebug( BaseMessages.getString( PKG, MAPPED_SUCCESSFULLY ) );

    // This will block until rowThreshold is reached, or there are no more rows
    LOG.logDebug( BaseMessages.getString( PKG, COLLECTING_ROWS, rowThreshold + 1 ) );
    List<Row> rows = output.takeAsList( rowThreshold + 1 );
    LOG.logDebug( BaseMessages.getString( PKG, COLLECTED_ROWS, rows.size(), rowThreshold ) );

    if ( rows.size() > rowThreshold ) {
      LOG.logDebug( BaseMessages.getString( PKG, THRESHOLD_EXCEEDED, rows.size(), rowThreshold ) );

      // consistent with kettle, log the final row that caused abort
      String abortError = BaseMessages.getString( PKG, ROW_CAUSING_ABORT, rowThreshold, rows.get( rows.size() - 1 ) );
      if ( !isNullOrEmpty( message ) ) {
        abortError = abortError + System.lineSeparator() + message;
      }
      subscriber.getLogger().error( abortError );
      LOG.logError( BaseMessages.getString( PKG, ABORT_TRIGGERED, abortError ) );

      if ( abortWithError ) {
        LOG.logDebug( BaseMessages.getString( PKG, ABORTING_WITH_ERROR ) );
        metricsAccumulator.addRowError();
        // updating status to failed will end the trans
        subscriber.updateStatus( Status.FAILED,
          Optional.ofNullable( message ).orElse( BaseMessages.getString( PKG, ABORT_REACHED ) ) );
        LOG.logError( BaseMessages.getString( PKG, STATUS_UPDATED_FAILED ) );
      } else {
        LOG.logDebug( BaseMessages.getString( PKG, ABORTING_WITHOUT_ERROR ) );
        subscriber.updateStatus( Status.FINISHED, message );
        executionContext.stopTransformation();
        LOG.logDebug( BaseMessages.getString( PKG, TRANSFORMATION_STOPPED ) );
      }
    } else {
      LOG.logDebug( BaseMessages.getString( PKG, WITHIN_THRESHOLD, rows.size(), rowThreshold ) );
    }

    Dataset<Row> result = rows.isEmpty() ? this.emptyDataset() : spark().createDataFrame( rows, structType );
    LOG.logDebug( BaseMessages.getString( PKG, RETURNING_DATASET, rows.size() ) );
    return result;
  }
}
