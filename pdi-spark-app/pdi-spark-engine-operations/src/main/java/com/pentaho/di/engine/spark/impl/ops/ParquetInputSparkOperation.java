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
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.functions.FileInputContentFunction;
import com.pentaho.di.engine.spark.impl.functions.SparkToKettleRowFunction;
import com.pentaho.di.engine.spark.impl.ops.util.FileUtil;
import com.pentaho.di.engine.spark.impl.typehandling.ParquetTypeMapper;
import com.pentaho.di.engine.spark.spi.RegisteredFunction;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;
import org.pentaho.big.data.kettle.plugins.formats.parquet.input.ParquetInputMetaBase;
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

import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import scala.jdk.CollectionConverters;

@SuppressWarnings( "serial" )
@SparkOperationMapping( stepIds = { "ParquetInput" } )
public class ParquetInputSparkOperation extends BaseSparkOperation {

  private static final Class<?> PKG = ParquetInputSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( ParquetInputSparkOperation.class );

  // Message keys
  private static final String INITIALIZING_OPERATION = "ParquetInputSparkOperation.InitializingOperation";
  private static final String PARQUET_INPUT_CONFIGURED = "ParquetInputSparkOperation.ParquetInputConfigured";
  private static final String DATA_LOCATION = "ParquetInputSparkOperation.DataLocation";
  private static final String INPUT_FIELDS_COUNT = "ParquetInputSparkOperation.InputFieldsCount";
  private static final String STEP_NAME = "ParquetInputSparkOperation.StepName";
  private static final String IGNORE_EMPTY_FOLDER = "ParquetInputSparkOperation.IgnoreEmptyFolder";
  private static final String INITIALIZATION_COMPLETED = "ParquetInputSparkOperation.InitializationCompleted";
  private static final String APPLYING_OPERATION = "ParquetInputSparkOperation.ApplyingOperation";
  private static final String METRICS_ACCUMULATOR_CONFIGURED = "ParquetInputSparkOperation.MetricsAccumulatorConfigured";
  private static final String APPLY_COMPLETED = "ParquetInputSparkOperation.ApplyCompleted";
  private static final String STARTING_FILE_LOADING = "ParquetInputSparkOperation.StartingFileLoading";
  private static final String SPARK_SESSION_OBTAINED = "ParquetInputSparkOperation.SparkSessionObtained";
  private static final String RESOLVING_FILE_PATHS = "ParquetInputSparkOperation.ResolvingFilePaths";
  private static final String FILES_FOUND = "ParquetInputSparkOperation.FilesFound";
  private static final String FILE_NUMBER = "ParquetInputSparkOperation.FileNumber";
  private static final String NO_FILES_EMPTY_DATASET = "ParquetInputSparkOperation.NoFilesEmptyDataset";
  private static final String NO_FILES_FOUND = "ParquetInputSparkOperation.NoFilesFound";
  private static final String NO_FILES_TO_PROCESS = "ParquetInputSparkOperation.NoFilesToProcess";
  private static final String LOADING_DATASET = "ParquetInputSparkOperation.LoadingDataset";
  private static final String SCHEMA_LOADED = "ParquetInputSparkOperation.SchemaLoaded";
  private static final String FIELD_INFO = "ParquetInputSparkOperation.FieldInfo";
  private static final String CREATING_TYPE_MAPPER = "ParquetInputSparkOperation.CreatingTypeMapper";
  private static final String METRICS_CONFIGURED = "ParquetInputSparkOperation.MetricsConfigured";
  private static final String CREATING_ROW_FUNCTION = "ParquetInputSparkOperation.CreatingRowFunction";
  private static final String PROCESSING_COMPLETED = "ParquetInputSparkOperation.ProcessingCompleted";
  private static final String ERROR_PROCESSING_FILES = "ParquetInputSparkOperation.ErrorProcessingFiles";
  private static final String EXCEPTION_TYPE = "ParquetInputSparkOperation.ExceptionType";
  private static final String CAUSED_BY = "ParquetInputSparkOperation.CausedBy";
  private static final String CREATING_STRUCT_TYPE = "ParquetInputSparkOperation.CreatingStructType";
  private static final String ROW_METADATA_FIELDS = "ParquetInputSparkOperation.RowMetadataFields";
  private static final String STRUCT_TYPE_CREATED = "ParquetInputSparkOperation.StructTypeCreated";
  private static final String FAILED_TO_CREATE_STRUCT_TYPE = "ParquetInputSparkOperation.FailedToCreateStructType";
  private static final String UNABLE_TO_CREATE_STRUCT_TYPE = "ParquetInputSparkOperation.UnableToCreateStructType";
  private static final String PARQUET_INPUT_ERROR = "ParquetInputSparkOperation.StepError";

  private final transient TransMeta transMeta;
  private final transient JavaSparkContext sparkContext;
  private final transient ParquetInputMetaBase fileMeta;

  @VisibleForTesting
  protected MetricsAccumulator metricsAccumulator;

  /**
   * Default Constructor
   * <p>
   * Called by reflection in {@link SparkOperationFactory}
   */
  @SuppressWarnings( "unused" )
  public ParquetInputSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                     JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    this( operation, stepMeta, sparkContext );
  }

  ParquetInputSparkOperation( Operation operation, StepMeta stepMeta, JavaSparkContext sparkContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    transMeta = stepMeta.getParentTransMeta();
    fileMeta = MetaHelper.getTypedStepMeta( stepMeta, ParquetInputMetaBase.class );
    this.sparkContext = sparkContext;

    LOG.logRowlevel( BaseMessages.getString( PKG, PARQUET_INPUT_CONFIGURED ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, DATA_LOCATION,
      fileMeta.getFilename() != null ? fileMeta.getFilename() : "N/A" ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_FIELDS_COUNT,
      fileMeta.getInputFields() != null ? fileMeta.getInputFields().length : 0 ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, STEP_NAME, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, IGNORE_EMPTY_FOLDER, fileMeta.isIgnoreEmptyFolder() ) );

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( ParquetInputSparkOperation::new, FileInputContentFunction::new,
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

    // TODO Investigate - I don't see why this is a driver action
    subscriber.setDatasetOutput( CompletableFuture.supplyAsync( readAction, subscriber::registerDriverAction ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, APPLY_COMPLETED, getId() ) );
  }

  @VisibleForTesting
  protected Dataset<Row> loadDefaultAction() {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_FILE_LOADING, getId() ) );
    long startTime = System.currentTimeMillis();

    SparkSession sparkSession = Util.getSparkSession();
    LOG.logRowlevel( BaseMessages.getString( PKG, SPARK_SESSION_OBTAINED ) );

    //PDI-17422 - This step does not have the option to include the search in subfolder, so it was needed to
    // force it.
    try {
      LOG.logRowlevel( BaseMessages.getString( PKG, RESOLVING_FILE_PATHS ) );
      List<String> files = FileInputResolver.getFiles( transMeta, fileMeta, sparkContext, true );
      files = Arrays.stream( FileUtil.translateUris( files.toArray( new String[0] ), transMeta ) ).toList();

      LOG.logDebug( BaseMessages.getString( PKG, FILES_FOUND, files.size() ) );
      for ( int i = 0; i < files.size(); i++ ) {
        LOG.logDebug( BaseMessages.getString( PKG, FILE_NUMBER, ( i + 1 ), files.get( i ) ) );
      }

      StructType structType = structType();

      // If folder is empty and ignoreEmptyFolder is selcted return empty dataset
      if ( files.size() == 0 && fileMeta.isIgnoreEmptyFolder() ) {
        LOG.logDebug( BaseMessages.getString( PKG, NO_FILES_EMPTY_DATASET ) );
        return spark().emptyDataset( Encoders.row( structType ) );
      }

      if ( files.isEmpty() ) {
        LOG.logError( BaseMessages.getString( PKG, NO_FILES_FOUND ) );
        throw new SparkEngineException( BaseMessages.getString( PKG, NO_FILES_TO_PROCESS ) );
      }
      LOG.logDebug( BaseMessages.getString( PKG, LOADING_DATASET, files.size() ) );
      Dataset<org.apache.spark.sql.Row> dataset = sparkSession.read()
        .parquet( CollectionConverters.IteratorHasAsScala( files.iterator() ).asScala().toSeq() );

      StructType schema = dataset.schema();
      LOG.logRowlevel( BaseMessages.getString( PKG, SCHEMA_LOADED, schema.fields().length ) );
      for ( int i = 0; i < schema.fields().length; i++ ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, FIELD_INFO, ( i + 1 ), schema.fields()[i].name(),
          schema.fields()[i].dataType().simpleString() ) );
      }

      LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_TYPE_MAPPER ) );
      ParquetTypeMapper typeMapper = new ParquetTypeMapper( fileMeta.getInputFields(), dataset.schema() );


      metricsAccumulator.setCountRowIn( false );
      LOG.logRowlevel( BaseMessages.getString( PKG, METRICS_CONFIGURED ) );

      LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_ROW_FUNCTION ) );
      SparkToKettleRowFunction rowFunction =
        new SparkToKettleRowFunction( operationUUID, transMeta.findStep( getId() ), metricsAccumulator, typeMapper );

      RegisteredFunction<Iterator<org.apache.spark.sql.Row>, Iterator<Row>> registeredFunction =
        rowFunction.asRegisteredFunction( fileMeta.getParentStepMeta().getStepID() );

      Dataset<Row> result = dataset.mapPartitions( registeredFunction.toMapPartitionsFunction(), Encoders.row( structType ) );

      long elapsedTime = System.currentTimeMillis() - startTime;
      LOG.logDebug( BaseMessages.getString( PKG, PROCESSING_COMPLETED, elapsedTime ) );

      return result;
    } catch ( Exception e ) {
      LOG.logError( BaseMessages.getString( PKG, ERROR_PROCESSING_FILES, getId(), e.getMessage() ), e );
      LOG.logError( BaseMessages.getString( PKG, EXCEPTION_TYPE, e.getClass().getName() ) );
      if ( e.getCause() != null ) {
        LOG.logError( BaseMessages.getString( PKG, CAUSED_BY, e.getCause().getMessage() ) );
      }
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), BaseMessages.getString( PKG, PARQUET_INPUT_ERROR ), e );
      return null;
    }
  }

  private StructType structType() {
    try {
      LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_STRUCT_TYPE ) );
      RowMetaInterface rowMeta = transMeta.getStepFields( fileMeta.getParentStepMeta() );
      LOG.logRowlevel( BaseMessages.getString( PKG, ROW_METADATA_FIELDS, rowMeta.size() ) );

      StructType structType = new StructTypeMapper( rowMeta ).schema();
      LOG.logRowlevel( BaseMessages.getString( PKG, STRUCT_TYPE_CREATED, structType.fields().length ) );

      return structType;
    } catch ( KettleStepException e ) {
      LOG.logError( BaseMessages.getString( PKG, FAILED_TO_CREATE_STRUCT_TYPE, e.getMessage() ), e );
      throw new SparkEngineException( BaseMessages.getString( PKG, UNABLE_TO_CREATE_STRUCT_TYPE ), e );
    }
  }
}
