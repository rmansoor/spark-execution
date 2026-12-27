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
import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.functions.FileInputContentFunction;
import com.pentaho.di.engine.spark.impl.functions.SparkToKettleRowFunction;
import com.pentaho.di.engine.spark.impl.ops.util.FileUtil;
import com.pentaho.di.engine.spark.impl.typehandling.AvroSpec;
import com.pentaho.di.engine.spark.impl.typehandling.AvroTypeMapper;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.vfs.KettleVFS;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.avro.input.AvroInputMetaBase;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

@SuppressWarnings( "serial" )
@SparkOperationMapping( stepIds = { "AvroInputNew" } )
public class AvroInputSparkOperation extends BaseSparkOperation {

  private static final Class<?> PKG = AvroInputSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( AvroInputSparkOperation.class );
  private static final String AVRO_FORMAT = "avro";

  // Message keys
  private static final String INITIALIZING_OPERATION = "AvroInputSparkOperation.InitializingOperation";
  private static final String AVRO_INPUT_CONFIGURED = "AvroInputSparkOperation.AvroInputConfigured";
  private static final String DATA_LOCATION = "AvroInputSparkOperation.DataLocation";
  private static final String INPUT_FIELDS_COUNT = "AvroInputSparkOperation.InputFieldsCount";
  private static final String STEP_NAME = "AvroInputSparkOperation.StepName";
  private static final String INITIALIZATION_COMPLETED = "AvroInputSparkOperation.InitializationCompleted";
  private static final String APPLYING_OPERATION = "AvroInputSparkOperation.ApplyingOperation";
  private static final String METRICS_ACCUMULATOR_CONFIGURED = "AvroInputSparkOperation.MetricsAccumulatorConfigured";
  private static final String APPLY_COMPLETED = "AvroInputSparkOperation.ApplyCompleted";
  private static final String STARTING_FILE_LOADING = "AvroInputSparkOperation.StartingFileLoading";
  private static final String SPARK_SESSION_OBTAINED = "AvroInputSparkOperation.SparkSessionObtained";
  private static final String PROCESSING_FILES = "AvroInputSparkOperation.ProcessingFiles";
  private static final String TRANSLATED_FILE_URI = "AvroInputSparkOperation.TranslatedFileURI";
  private static final String PATH_VALIDATION_SUCCESSFUL = "AvroInputSparkOperation.PathValidationSuccessful";
  private static final String LOADING_DATASET = "AvroInputSparkOperation.LoadingDataset";
  private static final String SCHEMA_LOADED = "AvroInputSparkOperation.SchemaLoaded";
  private static final String FIELD_INFO = "AvroInputSparkOperation.FieldInfo";
  private static final String METRICS_CONFIGURED = "AvroInputSparkOperation.MetricsConfigured";
  private static final String CREATING_TYPE_MAPPER = "AvroInputSparkOperation.CreatingTypeMapper";
  private static final String CREATING_ROW_FUNCTION = "AvroInputSparkOperation.CreatingRowFunction";
  private static final String ROW_METADATA_FIELDS = "AvroInputSparkOperation.RowMetadataFields";
  private static final String OUTPUT_STRUCT_TYPE_CREATED = "AvroInputSparkOperation.OutputStructTypeCreated";
  private static final String PROCESSING_COMPLETED = "AvroInputSparkOperation.ProcessingCompleted";
  private static final String ERROR_CREATING_STRUCT_TYPE = "AvroInputSparkOperation.ErrorCreatingStructType";
  private static final String UNABLE_TO_CREATE_STRUCT_TYPE = "AvroInputSparkOperation.UnableToCreateStructType";
  private static final String FILE_SYSTEM_ERROR = "AvroInputSparkOperation.FileSystemError";
  private static final String UNABLE_TO_TRANSLATE_URI = "AvroInputSparkOperation.UnableToTranslateURI";
  private static final String UNEXPECTED_ERROR = "AvroInputSparkOperation.UnexpectedError";

  private final TransMeta transMeta;
  private final JavaSparkContext sparkContext;

  private final AvroInputMetaBase avroInputMetaBase;
  private final StepMeta stepMeta;
  private MetricsAccumulator metricsAccumulator;

  @SuppressWarnings( "unused" )
  public AvroInputSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                  JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    this( operation, stepMeta, sparkContext );
  }

  AvroInputSparkOperation( Operation operation, StepMeta stepMeta, JavaSparkContext sparkContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    transMeta = stepMeta.getParentTransMeta();
    this.stepMeta = stepMeta;
    avroInputMetaBase = MetaHelper.getTypedStepMeta( stepMeta, AvroInputMetaBase.class );
    this.sparkContext = sparkContext;

    LOG.logRowlevel( BaseMessages.getString( PKG, AVRO_INPUT_CONFIGURED ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, DATA_LOCATION, avroInputMetaBase.getDataLocation() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_FIELDS_COUNT, avroInputMetaBase.getInputFields() != null ? avroInputMetaBase.getInputFields().length : 0 ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, STEP_NAME, stepMeta.getName() ) );

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( AvroInputSparkOperation::new, FileInputContentFunction::new,
      SparkToKettleRowFunction::new );
  }

  @Override
  public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_OPERATION, getId() ) );

    this.metricsAccumulator = subscriber.getMetricsAccumulator();
    LOG.logRowlevel( BaseMessages.getString( PKG, METRICS_ACCUMULATOR_CONFIGURED, getId() ) );

    subscriber.setDatasetOutput(
      CompletableFuture.supplyAsync( this::loadDefaultAction, subscriber::registerDriverAction ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, APPLY_COMPLETED, getId() ) );
  }

  @VisibleForTesting
  protected Dataset<Row> loadDefaultAction() {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_FILE_LOADING, getId() ) );

    try {
      SparkSession sparkSession = Util.getSparkSession();
      LOG.logRowlevel( BaseMessages.getString( PKG, SPARK_SESSION_OBTAINED ) );

      String dataLocation = avroInputMetaBase.getDataLocation();
      LOG.logRowlevel( BaseMessages.getString( PKG, PROCESSING_FILES, dataLocation ) );

      String uri = FileUtil.translateUri( dataLocation, transMeta );
      LOG.logRowlevel( BaseMessages.getString( PKG, TRANSLATED_FILE_URI, uri ) );

      FileUtil.assertHadoopPathExists( uri, sparkContext.hadoopConfiguration() );
      LOG.logRowlevel( BaseMessages.getString( PKG, PATH_VALIDATION_SUCCESSFUL ) );

      LOG.logDebug( BaseMessages.getString( PKG, LOADING_DATASET, uri ) );
      Dataset<org.apache.spark.sql.Row> rowDataset = sparkSession
        .read()
        .format( AVRO_FORMAT )
        .load( uri );

      StructType schema = rowDataset.schema();
      LOG.logRowlevel( BaseMessages.getString( PKG, SCHEMA_LOADED, schema.fields().length ) );
      for ( int i = 0; i < schema.fields().length; i++ ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, FIELD_INFO, i + 1, schema.fields()[i].name(), schema.fields()[i].dataType().simpleString() ) );
      }

      metricsAccumulator.setCountRowIn( false );
      LOG.logRowlevel( BaseMessages.getString( PKG, METRICS_CONFIGURED ) );

      LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_TYPE_MAPPER ) );
      AvroTypeMapper typeMapper =
        new AvroTypeMapper( avroInputMetaBase.getInputFields(), rowDataset.schema(), AvroSpec.DataType.class );

      LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_ROW_FUNCTION ) );
      MapPartitionsFunction<Row, Row> function =
        new SparkToKettleRowFunction( operationUUID, transMeta.findStep( getId() ), metricsAccumulator,
          typeMapper )
          .asRegisteredFunction( avroInputMetaBase.getParentStepMeta().getStepID() ).toMapPartitionsFunction();

      RowMetaInterface rowMeta = transMeta.getStepFields( stepMeta.getName() );
      LOG.logRowlevel( BaseMessages.getString( PKG, ROW_METADATA_FIELDS, rowMeta.size() ) );

      StructType structType = new StructTypeMapper( rowMeta ).schema();
      LOG.logRowlevel( BaseMessages.getString( PKG, OUTPUT_STRUCT_TYPE_CREATED, structType.fields().length ) );

      Dataset<Row> result = rowDataset.mapPartitions( function, Encoders.row( structType ) );
      // count() runs a Spark job over everything upstream (a full read here): only when debug logging is on
      if ( LOG.isDebug() ) {
        LOG.logDebug( BaseMessages.getString( PKG, PROCESSING_COMPLETED, result.count() ) );
      }

      return result;

    } catch ( KettleException e ) {
      LOG.logError( BaseMessages.getString( PKG, ERROR_CREATING_STRUCT_TYPE, e.getMessage() ), e );
      throw new SparkEngineException( BaseMessages.getString( PKG, UNABLE_TO_CREATE_STRUCT_TYPE ), e );
    } catch ( FileSystemException e ) {
      LOG.logError( BaseMessages.getString( PKG, FILE_SYSTEM_ERROR, e.getMessage() ), e );
      throw new SparkEngineException( BaseMessages.getString( PKG, UNABLE_TO_TRANSLATE_URI ), e );
    } catch ( Exception e ) {
      LOG.logError( BaseMessages.getString( PKG, UNEXPECTED_ERROR, e.getMessage() ), e );
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
      return emptyDataset();
    }
  }
}
