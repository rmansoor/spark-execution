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
import com.google.common.collect.ImmutableMap;
import com.pentaho.di.engine.spark.annotations.DatasetTunable;
import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.FinalOperationEvent;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.exception.SparkOperationException;
import com.pentaho.di.engine.spark.impl.functions.FileOutputContentFunction;
import com.pentaho.di.engine.spark.impl.functions.SparkToKettleRowFunction;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.engine.spark.impl.ops.util.FieldUtil;
import com.pentaho.di.engine.spark.impl.ops.util.FileUtil;
import com.pentaho.di.engine.spark.impl.typehandling.FileOutputStructTypeMapper;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.spi.RowUtil;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.hadoop.fs.Path;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.util.Utils;
import org.pentaho.di.core.variables.Variables;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.textfileoutput.TextFileField;
import org.pentaho.di.trans.steps.textfileoutput.TextFileOutput;
import org.pentaho.di.trans.steps.textfileoutput.TextFileOutputMeta;

import java.io.File;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

@DatasetTunable
@SparkOperationMapping( stepIds = { "TextFileOutput", "HadoopFileOutputPlugin" } )
public class FileOutputSparkOperation extends BaseSparkOperation {
  private static final Class<?> PKG = FileOutputSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( FileOutputSparkOperation.class );

  // Message keys
  private static final String ERROR_INITIALIZING = "FileOutputSparkOperation.ErrorInitializing";
  private static final String INITIALIZING_OPERATION = "FileOutputSparkOperation.InitializingOperation";
  private static final String OPERATION_UUID = "FileOutputSparkOperation.OperationUUID";
  private static final String FINAL_OPERATION = "FileOutputSparkOperation.FinalOperation";
  private static final String FILE_NAME = "FileOutputSparkOperation.FileName";
  private static final String SEPARATOR = "FileOutputSparkOperation.Separator";
  private static final String ENCLOSURE = "FileOutputSparkOperation.Enclosure";
  private static final String HEADER_ENABLED = "FileOutputSparkOperation.HeaderEnabled";
  private static final String FILE_APPENDED = "FileOutputSparkOperation.FileAppended";
  private static final String ADD_TO_RESULT_FILES = "FileOutputSparkOperation.AddToResultFiles";
  private static final String DATE_IN_FILENAME = "FileOutputSparkOperation.DateInFilename";
  private static final String TIME_IN_FILENAME = "FileOutputSparkOperation.TimeInFilename";
  private static final String OUTPUT_FIELDS_COUNT = "FileOutputSparkOperation.OutputFieldsCount";
  private static final String STARTING_APPLY = "FileOutputSparkOperation.StartingApply";
  private static final String EXPECTED_OUTPUTS_COUNT = "FileOutputSparkOperation.ExpectedOutputsCount";
  private static final String METRICS_INITIALIZED = "FileOutputSparkOperation.MetricsInitialized";
  private static final String ROW_METADATA_FIELDS = "FileOutputSparkOperation.RowMetadataFields";
  private static final String DATASET_OBTAINED = "FileOutputSparkOperation.DatasetObtained";
  private static final String OUTPUT_FIELD_NAMES = "FileOutputSparkOperation.OutputFieldNames";
  private static final String ADDING_DATASET_OUTPUT = "FileOutputSparkOperation.AddingDatasetOutput";
  private static final String TARGET_FILE_URI = "FileOutputSparkOperation.TargetFileURI";
  private static final String FILE_SCHEME = "FileOutputSparkOperation.FileScheme";
  private static final String USING_FILE_ACTION = "FileOutputSparkOperation.UsingFileAction";
  private static final String APPLY_COMPLETED = "FileOutputSparkOperation.ApplyCompleted";
  private static final String STARTING_SAVE_ACTION = "FileOutputSparkOperation.StartingSaveAction";
  private static final String FILE_FORMAT_SET = "FileOutputSparkOperation.FileFormatSet";
  private static final String TARGET_URI = "FileOutputSparkOperation.TargetURI";
  private static final String ADDED_TO_RESULT_FILES = "FileOutputSparkOperation.AddedToResultFiles";
  private static final String FILE_PATH_FOR_SAVING = "FileOutputSparkOperation.FilePathForSaving";
  private static final String SAVE_MODE = "FileOutputSparkOperation.SaveMode";
  private static final String SEPARATOR_SUBSTITUTED = "FileOutputSparkOperation.SeparatorSubstituted";
  private static final String PROCESSING_FIXED_WIDTH = "FileOutputSparkOperation.ProcessingFixedWidth";
  private static final String CREATED_FIXED_WIDTH_DATASET = "FileOutputSparkOperation.CreatedFixedWidthDataset";
  private static final String WRITING_FIXED_WIDTH_HEADER = "FileOutputSparkOperation.WritingFixedWidthHeader";
  private static final String COLUMN_NAMES_HEADER = "FileOutputSparkOperation.ColumnNamesHeader";
  private static final String FIXED_WIDTH_HEADER_SAVED = "FileOutputSparkOperation.FixedWidthHeaderSaved";
  private static final String WRITING_FIXED_WIDTH_NO_HEADER = "FileOutputSparkOperation.WritingFixedWidthNoHeader";
  private static final String FIXED_WIDTH_NO_HEADER_SAVED = "FileOutputSparkOperation.FixedWidthNoHeaderSaved";
  private static final String PROCESSING_CSV = "FileOutputSparkOperation.ProcessingCsv";
  private static final String APPLIED_KETTLE_FORMATTING = "FileOutputSparkOperation.AppliedKettleFormatting";
  private static final String CSV_OPTIONS = "FileOutputSparkOperation.CsvOptions";
  private static final String CSV_SAVED = "FileOutputSparkOperation.CsvSaved";
  private static final String SENDING_FINAL_EVENT = "FileOutputSparkOperation.SendingFinalEvent";
  private static final String SAVE_ACTION_COMPLETED = "FileOutputSparkOperation.SaveActionCompleted";
  private static final String ERROR_SAVE_ACTION = "FileOutputSparkOperation.ErrorSaveAction";
  private static final String STARTING_LOCAL_SAVE = "FileOutputSparkOperation.StartingLocalSave";
  private static final String VERIFIED_FILE_SCHEME = "FileOutputSparkOperation.VerifiedFileScheme";
  private static final String CREATED_STEP = "FileOutputSparkOperation.CreatedStep";
  private static final String SET_VARIABLE_SPACE = "FileOutputSparkOperation.SetVariableSpace";
  private static final String STEP_INIT_RESULT = "FileOutputSparkOperation.StepInitResult";
  private static final String ROW_HANDLER_SET = "FileOutputSparkOperation.RowHandlerSet";
  private static final String STARTING_ROW_PROCESSING = "FileOutputSparkOperation.StartingRowProcessing";
  private static final String COMPLETED_ROW_PROCESSING = "FileOutputSparkOperation.CompletedRowProcessing";
  private static final String PROCESSED_NULL_ROW = "FileOutputSparkOperation.ProcessedNullRow";
  private static final String ADDING_RESULT_FILES = "FileOutputSparkOperation.AddingResultFiles";
  private static final String ADDED_RESULT_FILE = "FileOutputSparkOperation.AddedResultFile";
  private static final String ADDED_RESULT_FILES_COUNT = "FileOutputSparkOperation.AddedResultFilesCount";
  private static final String STEP_DISPOSED = "FileOutputSparkOperation.StepDisposed";
  private static final String LOCAL_SAVE_COMPLETED = "FileOutputSparkOperation.LocalSaveCompleted";
  private static final String STEP_INIT_FAILED = "FileOutputSparkOperation.StepInitFailed";
  private static final String ERROR_LOCAL_SAVE = "FileOutputSparkOperation.ErrorLocalSave";
  private static final String STARTING_KETTLE_FORMATTING = "FileOutputSparkOperation.StartingKettleFormatting";
  private static final String DATE_FIELD_PRESENT = "FileOutputSparkOperation.DateFieldPresent";
  private static final String APPLYING_KETTLE_FORMATTING = "FileOutputSparkOperation.ApplyingKettleFormatting";
  private static final String CREATED_TYPE_MAPPER = "FileOutputSparkOperation.CreatedTypeMapper";
  private static final String CREATED_CONVERTER_FUNCTION = "FileOutputSparkOperation.CreatedConverterFunction";
  private static final String KETTLE_FORMATTING_APPLIED = "FileOutputSparkOperation.KettleFormattingApplied";
  private static final String NO_DATE_FIELDS = "FileOutputSparkOperation.NoDateFields";
  private static final String STARTING_GET_URI = "FileOutputSparkOperation.StartingGetUri";
  private static final String BASE_FILENAME = "FileOutputSparkOperation.BaseFilename";
  private static final String ADDED_CUSTOM_DATETIME = "FileOutputSparkOperation.AddedCustomDatetime";
  private static final String ADDED_DATE_TO_FILENAME = "FileOutputSparkOperation.AddedDateToFilename";
  private static final String ADDED_TIME_TO_FILENAME = "FileOutputSparkOperation.AddedTimeToFilename";
  private static final String FINAL_FILENAME = "FileOutputSparkOperation.FinalFilename";
  private static final String CREATED_INITIAL_URI = "FileOutputSparkOperation.CreatedInitialUri";
  private static final String NO_SCHEME_DETECTED = "FileOutputSparkOperation.NoSchemeDetected";
  private static final String SET_SCHEME_HDFS = "FileOutputSparkOperation.SetSchemeHdfs";
  private static final String SET_SCHEME_FILE = "FileOutputSparkOperation.SetSchemeFile";
  private static final String SCHEME_SPECIFIED = "FileOutputSparkOperation.SchemeSpecified";
  private static final String TRANSLATED_URI = "FileOutputSparkOperation.TranslatedUri";
  private static final String FINAL_URI = "FileOutputSparkOperation.FinalUri";
  private static final String URI_SYNTAX_ERROR = "FileOutputSparkOperation.UriSyntaxError";
  private static final String FALLBACK_FILE_URI = "FileOutputSparkOperation.FallbackFileUri";
  private static final String FILESYSTEM_ERROR = "FileOutputSparkOperation.FilesystemError";
  private static final String KETTLE_ERROR = "FileOutputSparkOperation.KettleError";

  private static final String NONE = "NONE";

  private static final String DATE_PATTERN = "yyyMMdd";
  private static final String TIME_PATTERN = "HHmmss";

  // For the load operation of read format requires "csv" not "org.apache.spark.csv"
  private static final String CSV_FORMAT = "csv";
  private static final String HEADER = "header";
  private static final String QUOTE = "quote";
  private static final String QUOTE_ALL = "quoteAll";
  private static final String IGNORE_LEADING_WHITESPACE = "ignoreLeadingWhiteSpace";
  private static final String IGNORE_TRAILING_WHITESPACE = "ignoreTrailingWhiteSpace";
  private static final String SEP = "sep";

  private final transient TransMeta transMeta;
  private final transient TextFileOutputMeta fileMeta;
  private final transient JavaSparkContext sparkContext;

  private final AtomicReference<Object[]> nextRow = new AtomicReference<>();
  private final boolean isFinalOperation;
  private final LocalDateTime now;
  private MetricsAccumulator metricsAccumulator = MetricsAccumulator.empty();
  private FunctionLogger transLogger = FunctionLogger.empty();
  private FunctionLogger operationLogger = FunctionLogger.empty();
  private transient SparkEngineContext sparkEngineContext;
  private final transient Consumer<Dataset<Row>> defaultFileAction = this::saveDefaultAction;
  private final transient Consumer<Dataset<Row>> localFileAction = this::saveAsLocalFile;
  private transient Map<String, Consumer<Dataset<Row>>> fileActionMap =
    ImmutableMap.<String, Consumer<Dataset<Row>>>builder()
      .put( FileUtil.FILE, localFileAction )
      .build();


  @SuppressWarnings( "unused" )
  public FileOutputSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                   JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    super( operation );
    transMeta = stepMeta.getParentTransMeta();
    fileMeta = MetaHelper.getTypedStepMeta( stepMeta, TextFileOutputMeta.class );
    this.sparkContext = sparkContext;
    this.isFinalOperation = operation.getHopsOut() == null || operation.getHopsOut().isEmpty();
    now = LocalDateTime.now();
    sparkEngineContext = (SparkEngineContext) executionContext;

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OPERATION_UUID, getUUID() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, FINAL_OPERATION, isFinalOperation ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, FILE_NAME, fileMeta.getFileName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, SEPARATOR, fileMeta.getSeparator() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, ENCLOSURE, fileMeta.getEnclosure() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, HEADER_ENABLED, fileMeta.isHeaderEnabled() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, FILE_APPENDED, fileMeta.isFileAppended() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, ADD_TO_RESULT_FILES, fileMeta.isAddToResultFiles() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, DATE_IN_FILENAME, fileMeta.isDateInFilename() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, TIME_IN_FILENAME, fileMeta.isTimeInFilename() ) );
    if ( fileMeta.getOutputFields() != null ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, OUTPUT_FIELDS_COUNT, fileMeta.getOutputFields().length ) );
    }
  }

  @VisibleForTesting FileOutputSparkOperation( Operation operation, StepMeta stepMeta, JavaSparkContext sparkContext,
                                               ExecutionContext executionContext,
                                               Map<String, Consumer<Dataset<Row>>> fileActionMap ) {
    this( operation, null, stepMeta, sparkContext, executionContext );
    this.fileActionMap = fileActionMap;
  }

  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( FileOutputSparkOperation::new,
      FileOutputContentFunction::new, SparkToKettleRowFunction::new );
  }

  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  @Override public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_APPLY, getId() ) );

    SparkSession sparkSession = SparkSession.builder().getOrCreate();
    Set<SparkOperation> expectedOutputs = subscriber.getExpectedOutputs();
    metricsAccumulator = subscriber.getMetricsAccumulator();
    transLogger = Util.getTransformationLogger( subscriber );
    operationLogger = Util.getOperationLogger( subscriber );

    LOG.logDebug( BaseMessages.getString( PKG, EXPECTED_OUTPUTS_COUNT, expectedOutputs.size() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, METRICS_INITIALIZED, (metricsAccumulator != null) ) );

    RowMetaInterface rowMeta = MetaHelper.getRowMeta( fileMeta.getParentStepMeta() );
    StructType structType = new StructTypeMapper( rowMeta ).schema();
    LOG.logRowlevel( BaseMessages.getString( PKG, ROW_METADATA_FIELDS, rowMeta.size() ) );

    // Get dataset and drop any fields not included in the metadata
    final Dataset<Row> dataset = FieldUtil.removeUnusedFields(
      subscriber.getDatasetInput().orElseGet(
        () -> sparkSession.emptyDataset( Encoders.row( structType ) ) ),
      getOutputFieldNames() );

    LOG.logDebug( BaseMessages.getString( PKG, DATASET_OBTAINED ) );
    String[] outputFields = getOutputFieldNames();
    LOG.logRowlevel( BaseMessages.getString( PKG, OUTPUT_FIELD_NAMES, Arrays.toString( outputFields ) ) );

    // Forward output only if expected, to avoid extra work counting rows
    expectedOutputs.forEach( output -> {
      LOG.logRowlevel( BaseMessages.getString( PKG, ADDING_DATASET_OUTPUT, output.getUUID() ) );
      subscriber.addDatasetOutput( output, dataset );
    });

    URI fileUri = getUri();
    LOG.logDebug( BaseMessages.getString( PKG, TARGET_FILE_URI, fileUri ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, FILE_SCHEME, fileUri.getScheme() ) );

    //Ensure write finishes before shutdown
    Consumer<Dataset<Row>> fileAction = fileActionMap.getOrDefault( fileUri.getScheme(), defaultFileAction );
    LOG.logDebug( BaseMessages.getString( PKG, USING_FILE_ACTION, fileUri.getScheme() ) );
    subscriber.registerDriverAction( () -> fileAction.accept( dataset ) );

    LOG.logDebug( BaseMessages.getString( PKG, APPLY_COMPLETED, getId() ) );
  }

  private String[] getOutputFieldNames() {
    return Arrays.stream( fileMeta.getOutputFields() )
      .map( TextFileField::getName )
      .toArray( String[]::new );
  }

  /**
   * The default action converts Rows to Strings using kettle content logic, then uses Spark's .saveAsTextFile().
   */
  @VisibleForTesting
  protected void saveDefaultAction( Dataset<Row> dataset ) {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_SAVE_ACTION, getUUID() ) );

    try {
      fileMeta.setFileFormat( NONE );  // spark will take care of line endings.
      LOG.logRowlevel( BaseMessages.getString( PKG, FILE_FORMAT_SET ) );

      FileOutputContentFunction partMap =
        new FileOutputContentFunction( operationUUID, transMeta.findStep( getId() ), metricsAccumulator, transLogger,
          operationLogger );

      URI uri = getUri();
      LOG.logDebug( BaseMessages.getString( PKG, TARGET_URI, uri ) );

      if ( fileMeta.isAddToResultFiles() ) {
        sparkEngineContext.addResultFile( uri.getPath() );
        LOG.logRowlevel( BaseMessages.getString( PKG, ADDED_TO_RESULT_FILES, uri.getPath() ) );
      }

      String fileToSave = uri.toString();
      LOG.logRowlevel( BaseMessages.getString( PKG, FILE_PATH_FOR_SAVING, fileToSave ) );

      SaveMode saveMode = SaveMode.Overwrite;
      if ( fileMeta.isFileAppended() ) {
        saveMode = SaveMode.Append;
      }
      LOG.logDebug( BaseMessages.getString( PKG, SAVE_MODE, saveMode ) );

      String separator = environmentSubstitute( fileMeta.getSeparator() );
      LOG.logRowlevel( BaseMessages.getString( PKG, SEPARATOR_SUBSTITUTED, separator ) );

      if ( separator.isEmpty() ) {
        LOG.logDebug( BaseMessages.getString( PKG, PROCESSING_FIXED_WIDTH ) );

        // Flatten the row's columns into a string.
        Dataset<String> fixedDataset = dataset.mapPartitions(
          partMap.asMapPartitionsFunction( fileMeta.getParentStepMeta().getStepID() ), Encoders.STRING() );
        LOG.logRowlevel( BaseMessages.getString( PKG, CREATED_FIXED_WIDTH_DATASET ) );

        if ( fileMeta.isHeaderEnabled() ) {
          LOG.logDebug( BaseMessages.getString( PKG, WRITING_FIXED_WIDTH_HEADER ) );
          // Prepend column the names to the dataset and save the dataset
          String columnNames = String.join( ",", Arrays.asList( dataset.columns() ) ).replace( ",", "" );
          LOG.logRowlevel( BaseMessages.getString( PKG, COLUMN_NAMES_HEADER, columnNames ) );

          fixedDataset.toDF( columnNames ).write().format( CSV_FORMAT )
            .option( HEADER, fileMeta.isHeaderEnabled() )
            .option( IGNORE_LEADING_WHITESPACE, false )
            .option( IGNORE_TRAILING_WHITESPACE, false )
            .option( QUOTE, fileMeta.getEnclosure() )
            .mode( saveMode )
            .save( fileToSave );
          LOG.logDebug( BaseMessages.getString( PKG, FIXED_WIDTH_HEADER_SAVED ) );
        } else {
          LOG.logDebug( BaseMessages.getString( PKG, WRITING_FIXED_WIDTH_NO_HEADER ) );
          // Since we are not dealing with headers we can just write out the dataset of strings.
          fixedDataset.write().mode( saveMode ).text( fileToSave );
          LOG.logDebug( BaseMessages.getString( PKG, FIXED_WIDTH_NO_HEADER_SAVED ) );
        }
      } else {
        LOG.logDebug( BaseMessages.getString( PKG, PROCESSING_CSV, separator ) );

        // Save the dataset in csv file format. Note FileOutput Step
        // does not support setting the esacpe character. Spark does
        // support escape and escape quotes.
        Dataset<Row> formattedDs = applyKettleFormatting( dataset );
        LOG.logRowlevel( BaseMessages.getString( PKG, APPLIED_KETTLE_FORMATTING ) );

        LOG.logRowlevel( BaseMessages.getString( PKG, CSV_OPTIONS, fileMeta.isHeaderEnabled(),
                        fileMeta.isEnclosureForced(), environmentSubstitute( fileMeta.getEnclosure() ) ) );

        formattedDs.write().format( CSV_FORMAT )
          .option( SEP, separator )
          .option( HEADER, fileMeta.isHeaderEnabled() )
          .option( QUOTE_ALL, fileMeta.isEnclosureForced() )
          .option( IGNORE_LEADING_WHITESPACE, false )
          .option( IGNORE_TRAILING_WHITESPACE, false )
          .option( QUOTE, environmentSubstitute( fileMeta.getEnclosure() ) )
          .mode( saveMode )
          .save( fileToSave );
        LOG.logDebug( BaseMessages.getString( PKG, CSV_SAVED ) );
      }

      if ( isFinalOperation ) {
        LOG.logDebug( BaseMessages.getString( PKG, SENDING_FINAL_EVENT, getUUID() ) );
        FinalOperationEvent.sendEvent( sparkContext, getUUID() );
      }

      LOG.logDebug( BaseMessages.getString( PKG, SAVE_ACTION_COMPLETED ) );
    } catch ( Exception e ) {
      LOG.logError( BaseMessages.getString( PKG, ERROR_SAVE_ACTION, e.getMessage() ), e );
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
    }
  }

  private void saveAsLocalFile( Dataset<Row> dataset ) {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_LOCAL_SAVE, getUUID() ) );

    try {
      Preconditions.checkArgument( FileUtil.FILE.equals( getUri().getScheme() ) );
      LOG.logRowlevel( BaseMessages.getString( PKG, VERIFIED_FILE_SCHEME ) );

      TextFileOutput step = Util.getTypedStep( transMeta, operation.getId(), TextFileOutput.class );
      step.setInputRowMeta( MetaHelper.getPrevStepFields( transMeta, getId() ) );
      LOG.logRowlevel( BaseMessages.getString( PKG, CREATED_STEP ) );

      //This next lines is to avoid a NPE when something goes wrong on step.init
      if ( step.getParentVariableSpace() == null ) {
        step.setParentVariableSpace( new Variables() );
        LOG.logRowlevel( BaseMessages.getString( PKG, SET_VARIABLE_SPACE ) );
      }

      boolean stepInitialized = step.init( step.getStepMeta().getStepMetaInterface(), step.getStepDataInterface() );
      LOG.logDebug( BaseMessages.getString( PKG, STEP_INIT_RESULT, stepInitialized, step.getErrors() ) );

      if ( stepInitialized && step.getErrors() == 0 ) {
        step.setRowHandler( Util.rowGetter( nextRow::get ) );
        LOG.logRowlevel( BaseMessages.getString( PKG, ROW_HANDLER_SET ) );

        LOG.logDebug( BaseMessages.getString( PKG, STARTING_ROW_PROCESSING ) );
        // processRow for each Row from the RDD.
        dataset.toLocalIterator().forEachRemaining( row -> processRow( step, row ) );
        LOG.logDebug( BaseMessages.getString( PKG, COMPLETED_ROW_PROCESSING ) );

        // Final, NULL row for special eof handling
        RowMetaInterface rowMeta = MetaHelper.getRowMeta( transMeta, operation.getId() );
        Object[] values = new Object[ rowMeta.size() ];
        Arrays.fill( values, null );
        processRow( step, new KettleRow( rowMeta, values ) );
        LOG.logRowlevel( BaseMessages.getString( PKG, PROCESSED_NULL_ROW ) );

        if ( fileMeta.isAddToResultFiles() ) {
          LOG.logDebug( BaseMessages.getString( PKG, ADDING_RESULT_FILES ) );
          // add result files from TextFileOutput to SparkEngineContext, Map key is the filename
          step.getResultFiles().forEach( ( fileName, resultFile ) -> {
            sparkEngineContext.addResultFile( fileName );
            LOG.logRowlevel( BaseMessages.getString( PKG, ADDED_RESULT_FILE, fileName ) );
          });
          LOG.logDebug( BaseMessages.getString( PKG, ADDED_RESULT_FILES_COUNT, step.getResultFiles().size() ) );
        }

        step.dispose( step.getStepMeta().getStepMetaInterface(), step.getStepDataInterface() );
        LOG.logRowlevel( BaseMessages.getString( PKG, STEP_DISPOSED ) );

        if ( isFinalOperation ) {
          LOG.logDebug( BaseMessages.getString( PKG, SENDING_FINAL_EVENT, getUUID() ) );
          FinalOperationEvent.sendEvent( sparkContext, getUUID() );
        }

        LOG.logDebug( BaseMessages.getString( PKG, LOCAL_SAVE_COMPLETED ) );
      } else {
        // something went wrong initializing this step
        LOG.logError( BaseMessages.getString( PKG, STEP_INIT_FAILED, operation.getId() ) );
        RuntimeException initError = new RuntimeException( BaseMessages.getString( PKG, ERROR_INITIALIZING, operation.getId() ) );
        OperationErrorEvent.sendEvent( sparkContext, getUUID(), initError );
        throw initError;
      }
    } catch ( Exception e ) {
      LOG.logError( BaseMessages.getString( PKG, ERROR_LOCAL_SAVE, e.getMessage() ), e );
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
    }
  }

  private void processRow( TextFileOutput step, Row row ) {
    nextRow.set( RowUtil.getObjects( row ) );
    try {
      if ( step.processRow( step.getStepMeta().getStepMetaInterface(), step.getStepDataInterface() ) ) {
        //metrics - rowIn rowOut
        metricsAccumulator.addRowIn();
        metricsAccumulator.addRowOut();
      }
    } catch ( KettleException e ) {
      OperationErrorEvent.sendEvent( sparkContext, this.getUUID(), e );
    }
  }

  private Dataset<Row> applyKettleFormatting( Dataset<Row> input ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, STARTING_KETTLE_FORMATTING, getUUID() ) );

    boolean isDateFieldPresent = Arrays.stream( input.schema().fields() )
      .anyMatch( f -> f.dataType() == DataTypes.DateType );

    LOG.logRowlevel( BaseMessages.getString( PKG, DATE_FIELD_PRESENT, isDateFieldPresent ) );

    if ( isDateFieldPresent ) {
      LOG.logDebug( BaseMessages.getString( PKG, APPLYING_KETTLE_FORMATTING ) );

      FileOutputStructTypeMapper typeMapper =
        new FileOutputStructTypeMapper( MetaHelper.getRowMeta( fileMeta.getParentStepMeta() ) );
      LOG.logRowlevel( BaseMessages.getString( PKG, CREATED_TYPE_MAPPER ) );

      SparkToKettleRowFunction fileOutputConverterFunction =
        new SparkToKettleRowFunction( operationUUID, fileMeta.getParentStepMeta(), metricsAccumulator, typeMapper );
      LOG.logRowlevel( BaseMessages.getString( PKG, CREATED_CONVERTER_FUNCTION ) );

      Dataset<Row> result = input.mapPartitions(
        fileOutputConverterFunction.asMapPartitionsFunction( fileMeta.getParentStepMeta().getStepID() ),
        Encoders.row( typeMapper.schemaForRead() )
      );

      LOG.logDebug( BaseMessages.getString( PKG, KETTLE_FORMATTING_APPLIED ) );
      return result;
    }

    LOG.logRowlevel( BaseMessages.getString( PKG, NO_DATE_FIELDS ) );
    return input;
  }

  @VisibleForTesting
  URI getUri() {
    LOG.logRowlevel( BaseMessages.getString( PKG, STARTING_GET_URI, getUUID() ) );

    String fileName = environmentSubstitute( fileMeta.getFileName() );
    LOG.logRowlevel( BaseMessages.getString( PKG, BASE_FILENAME, fileName ) );

    if ( fileMeta.isSpecifyingFormat() && !Utils.isEmpty( fileMeta.getDateTimeFormat() ) ) {
      String dateTimeFormatted = now.format( DateTimeFormatter.ofPattern( fileMeta.getDateTimeFormat() ) );
      fileName += dateTimeFormatted;
      LOG.logRowlevel( BaseMessages.getString( PKG, ADDED_CUSTOM_DATETIME, dateTimeFormatted ) );
    } else {
      if ( fileMeta.isDateInFilename() ) {
        String dateFormatted = "_" + now.format( DateTimeFormatter.ofPattern( DATE_PATTERN ) );
        fileName += dateFormatted;
        LOG.logRowlevel( BaseMessages.getString( PKG, ADDED_DATE_TO_FILENAME, dateFormatted ) );
      }
      if ( fileMeta.isTimeInFilename() ) {
        String timeFormatted = "_" + now.format( DateTimeFormatter.ofPattern( TIME_PATTERN ) );
        fileName += timeFormatted;
        LOG.logRowlevel( BaseMessages.getString( PKG, ADDED_TIME_TO_FILENAME, timeFormatted ) );
      }
    }

    LOG.logDebug( BaseMessages.getString( PKG, FINAL_FILENAME, fileName ) );

    try {
      //escape file name to avoid white spaces
      //and remove double slashes
      Path path = new Path( fileName );
      URI uri = path.toUri();
      LOG.logRowlevel( BaseMessages.getString( PKG, CREATED_INITIAL_URI, uri ) );

      if ( uri.getScheme() == null ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, NO_SCHEME_DETECTED ) );

        // Check if we have hadoop step with unspecified protocol in the file name.
        if ( fileMeta.getParentStepMeta().getStepID().matches( ".*[Hh]adoop.*" ) ) {
          uri = new URI( FileUtil.HDFS, uri.getHost(), uri.getPath(), uri.getFragment() );
          LOG.logDebug( BaseMessages.getString( PKG, SET_SCHEME_HDFS ) );
        } else {
          // default to local file system if no scheme specified
          uri = new URI( FileUtil.FILE, uri.getHost(), uri.getPath(), uri.getFragment() );
          LOG.logDebug( BaseMessages.getString( PKG, SET_SCHEME_FILE ) );
        }
      } else {
        LOG.logRowlevel( BaseMessages.getString( PKG, SCHEME_SPECIFIED, uri.getScheme() ) );
        fileName = FileUtil.translateUri( fileName, transMeta );
        LOG.logRowlevel( BaseMessages.getString( PKG, TRANSLATED_URI, fileName ) );
        Path translatedPath = new Path( fileName );
        uri = translatedPath.toUri();
      }

      LOG.logDebug( BaseMessages.getString( PKG, FINAL_URI, uri ) );
      return uri;
    } catch ( URISyntaxException e ) {
      LOG.logError( BaseMessages.getString( PKG, URI_SYNTAX_ERROR, e.getMessage() ) );
      // Try it as a file, then get the URI
      URI fileUri = new File( fileName ).toURI();
      LOG.logRowlevel( BaseMessages.getString( PKG, FALLBACK_FILE_URI, fileUri ) );
      return fileUri;
    } catch ( FileSystemException e ) {
      LOG.logError( BaseMessages.getString( PKG, FILESYSTEM_ERROR, e.getMessage() ), e );
      throw new SparkOperationException( "Unable to translate URI paths", e );
    }
  }

  private String environmentSubstitute( String s ) {
    return transMeta.environmentSubstitute( s );
  }

}

