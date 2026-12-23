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

import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.functions.FileInputContentFunction;
import com.pentaho.di.engine.spark.impl.functions.SparkToKettleRowFunction;
import com.pentaho.di.engine.spark.impl.ops.util.FileUtil;
import com.pentaho.di.engine.spark.impl.typehandling.OrcSpec;
import com.pentaho.di.engine.spark.impl.typehandling.OrcTypeMapper;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructType;
import org.pentaho.big.data.kettle.plugins.formats.orc.input.OrcInputMetaBase;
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

import java.nio.file.FileSystemException;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;

@SparkOperationMapping( stepIds = { "OrcInput" } )
public class OrcInputSparkOperation extends BaseSparkOperation {

  private static final long serialVersionUID = -7371722688423186458L;
  private static final Class<?> PKG = OrcInputSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( OrcInputSparkOperation.class );

  // Message keys
  private static final String INITIALIZING_OPERATION = "OrcInputSparkOperation.InitializingOperation";
  private static final String ORC_INPUT_CONFIGURED = "OrcInputSparkOperation.OrcInputConfigured";
  private static final String INPUT_FILENAME = "OrcInputSparkOperation.InputFilename";
  private static final String INPUT_FIELDS_COUNT = "OrcInputSparkOperation.InputFieldsCount";
  private static final String STEP_NAME = "OrcInputSparkOperation.StepName";
  private static final String INITIALIZATION_COMPLETED = "OrcInputSparkOperation.InitializationCompleted";
  private static final String APPLYING_OPERATION = "OrcInputSparkOperation.ApplyingOperation";
  private static final String METRICS_ACCUMULATOR_CONFIGURED = "OrcInputSparkOperation.MetricsAccumulatorConfigured";
  private static final String APPLY_COMPLETED = "OrcInputSparkOperation.ApplyCompleted";
  private static final String STARTING_FILE_LOADING = "OrcInputSparkOperation.StartingFileLoading";
  private static final String TRANSLATING_FILE_URI = "OrcInputSparkOperation.TranslatingFileURI";
  private static final String PROCESSING_FILE = "OrcInputSparkOperation.ProcessingFile";
  private static final String VALIDATING_FILE_PATH = "OrcInputSparkOperation.ValidatingFilePath";
  private static final String PATH_VALIDATION_SUCCESSFUL = "OrcInputSparkOperation.PathValidationSuccessful";
  private static final String LOADING_DATASET = "OrcInputSparkOperation.LoadingDataset";
  private static final String SCHEMA_LOADED = "OrcInputSparkOperation.SchemaLoaded";
  private static final String FIELD_INFO = "OrcInputSparkOperation.FieldInfo";
  private static final String METRICS_CONFIGURED = "OrcInputSparkOperation.MetricsConfigured";
  private static final String CREATING_TYPE_MAPPER = "OrcInputSparkOperation.CreatingTypeMapper";
  private static final String CREATING_ROW_FUNCTION = "OrcInputSparkOperation.CreatingRowFunction";
  private static final String ROW_METADATA_FIELDS = "OrcInputSparkOperation.RowMetadataFields";
  private static final String OUTPUT_STRUCT_TYPE_CREATED = "OrcInputSparkOperation.OutputStructTypeCreated";
  private static final String PROCESSING_COMPLETED = "OrcInputSparkOperation.ProcessingCompleted";
  private static final String DATASET_TRANSFORMATION_COMPLETE = "OrcInputSparkOperation.DatasetTransformationComplete";
  private static final String ERROR_CREATING_STRUCT_TYPE = "OrcInputSparkOperation.ErrorCreatingStructType";
  private static final String UNABLE_TO_CREATE_STRUCT_TYPE = "OrcInputSparkOperation.UnableToCreateStructType";
  private static final String FILE_SYSTEM_ERROR = "OrcInputSparkOperation.FileSystemError";
  private static final String FILE_PATH = "OrcInputSparkOperation.FilePath";
  private static final String UNABLE_TO_TRANSLATE_URI = "OrcInputSparkOperation.UnableToTranslateURI";
  private static final String UNEXPECTED_ERROR = "OrcInputSparkOperation.UnexpectedError";
  private static final String EXCEPTION_TYPE = "OrcInputSparkOperation.ExceptionType";
  private static final String CAUSED_BY = "OrcInputSparkOperation.CausedBy";

  private final TransMeta transMeta;

  private final OrcInputMetaBase orcInputMetaBase;
  private final StepMeta stepMeta;
  private MetricsAccumulator metricsAccumulator;
  private transient JavaSparkContext sparkContext;

  public OrcInputSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                 JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    this( operation, stepMeta, sparkContext );
  }

  protected OrcInputSparkOperation( Operation operation, StepMeta stepMeta, JavaSparkContext sparkContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    transMeta = stepMeta.getParentTransMeta();
    this.stepMeta = stepMeta;
    orcInputMetaBase = MetaHelper.getTypedStepMeta( stepMeta, OrcInputMetaBase.class );
    this.sparkContext = sparkContext;

    LOG.logRowlevel( BaseMessages.getString( PKG, ORC_INPUT_CONFIGURED ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_FILENAME,
      orcInputMetaBase.getFilename() != null ? orcInputMetaBase.getFilename() : "N/A" ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_FIELDS_COUNT,
      orcInputMetaBase.getInputFields() != null ? orcInputMetaBase.getInputFields().length : 0 ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, STEP_NAME, stepMeta.getName() ) );

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }


  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( OrcInputSparkOperation::new, FileInputContentFunction::new,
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

    Supplier<Dataset<Row>> readAction = this::loadDefaultAction;
    subscriber.setDatasetOutput( CompletableFuture.supplyAsync( readAction, subscriber::registerDriverAction ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, APPLY_COMPLETED, getId() ) );
  }


  private Dataset<Row> loadDefaultAction() {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_FILE_LOADING, getId() ) );
    long startTime = System.currentTimeMillis();

    try {
      LOG.logRowlevel( BaseMessages.getString( PKG, TRANSLATING_FILE_URI ) );
      String filename = FileUtil.translateUri( orcInputMetaBase.getFilename(), transMeta );
      LOG.logDebug( BaseMessages.getString( PKG, PROCESSING_FILE, filename ) );

      LOG.logRowlevel( BaseMessages.getString( PKG, VALIDATING_FILE_PATH ) );
      FileUtil.assertHadoopPathExists( filename, sparkContext.hadoopConfiguration() );
      LOG.logRowlevel( BaseMessages.getString( PKG, PATH_VALIDATION_SUCCESSFUL ) );

      LOG.logDebug( BaseMessages.getString( PKG, LOADING_DATASET, filename ) );
      Dataset<Row> rowDataset = spark().read().orc( filename );

      StructType schema = rowDataset.schema();
      LOG.logRowlevel( BaseMessages.getString( PKG, SCHEMA_LOADED, schema.fields().length ) );
      for ( int i = 0; i < schema.fields().length; i++ ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, FIELD_INFO, ( i + 1 ), schema.fields()[i].name(),
          schema.fields()[i].dataType().simpleString() ) );
      }

      metricsAccumulator.setCountRowIn( false );
      LOG.logRowlevel( BaseMessages.getString( PKG, METRICS_CONFIGURED ) );

      LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_TYPE_MAPPER ) );
      OrcTypeMapper typeMapper =
        new OrcTypeMapper( orcInputMetaBase.getInputFields(), rowDataset.schema(), OrcSpec.DataType.class );

      LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_ROW_FUNCTION ) );
      MapPartitionsFunction<Row, Row> function =
        new SparkToKettleRowFunction( operationUUID, transMeta.findStep( getId() ), metricsAccumulator,
          typeMapper )
          .asRegisteredFunction( orcInputMetaBase.getParentStepMeta().getStepID() ).toMapPartitionsFunction();

      LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_ROW_FUNCTION ) );
      RowMetaInterface rowMeta = transMeta.getStepFields( stepMeta.getName() );
      LOG.logRowlevel( BaseMessages.getString( PKG, ROW_METADATA_FIELDS, rowMeta.size() ) );

      StructType structType = new StructTypeMapper( rowMeta ).schema();
      LOG.logRowlevel( BaseMessages.getString( PKG, OUTPUT_STRUCT_TYPE_CREATED, structType.fields().length ) );

      Dataset<Row> result = rowDataset.mapPartitions( function, Encoders.row( structType ) );

      long elapsedTime = System.currentTimeMillis() - startTime;
      LOG.logDebug( BaseMessages.getString( PKG, PROCESSING_COMPLETED, elapsedTime ) );
      LOG.logDebug( BaseMessages.getString( PKG, DATASET_TRANSFORMATION_COMPLETE, getId() ) );

      return result;

    } catch ( KettleStepException e ) {
      LOG.logError( BaseMessages.getString( PKG, ERROR_CREATING_STRUCT_TYPE, e.getMessage() ), e );
      throw new SparkEngineException( BaseMessages.getString( PKG, UNABLE_TO_CREATE_STRUCT_TYPE ), e );
    } catch ( FileSystemException e ) {
      LOG.logError( BaseMessages.getString( PKG, FILE_SYSTEM_ERROR, e.getMessage() ), e );
      LOG.logError( BaseMessages.getString( PKG, FILE_PATH, orcInputMetaBase.getFilename() ) );
      throw new SparkEngineException( BaseMessages.getString( PKG, UNABLE_TO_TRANSLATE_URI ), e );
    } catch ( Exception e ) {
      LOG.logError( BaseMessages.getString( PKG, UNEXPECTED_ERROR, getId(), e.getMessage() ), e );
      LOG.logError( BaseMessages.getString( PKG, EXCEPTION_TYPE, e.getClass().getName() ) );
      if ( e.getCause() != null ) {
        LOG.logError( BaseMessages.getString( PKG, CAUSED_BY, e.getCause().getMessage() ) );
      }
      LOG.logError( BaseMessages.getString( PKG, FILE_PATH, orcInputMetaBase.getFilename() ) );
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
      return emptyDataset();
    }
  }
}
