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
import com.google.common.base.Suppliers;
import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.exception.SparkOperationException;
import com.pentaho.di.engine.spark.impl.functions.FileInputContentFunction;
import com.pentaho.di.engine.spark.impl.functions.FileInputConverterFunction;
import com.pentaho.di.engine.spark.impl.ops.util.FileUtil;
import com.pentaho.di.engine.spark.spi.RowUtil;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.exception.KettleValueException;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.fileinput.text.TextFileFilter;
import org.pentaho.di.trans.steps.fileinput.text.TextFileInputMeta;
import org.pentaho.metastore.api.IMetaStore;

import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;

@SparkOperationMapping( stepIds = { "TextFileInput", "HadoopFileInputPlugin" } )
public class FileInputSparkOperation extends BaseSparkOperation {
  private static final long serialVersionUID = 6935963394687169493L;
  private static final Class<?> PKG = FileInputSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( FileInputSparkOperation.class );

  // Message keys
  private static final String NO_SEPARATOR_DEFINED = "FileInputSparkOperation.NoSeparatorDefined";
  private static final String INITIALIZING_OPERATION = "FileInputSparkOperation.InitializingOperation";
  private static final String FILE_INPUT_CONFIG = "FileInputSparkOperation.FileInputConfiguration";
  private static final String STEP_NAME = "FileInputSparkOperation.StepName";
  private static final String OPERATION_UUID = "FileInputSparkOperation.OperationUUID";
  private static final String FILE_TYPE = "FileInputSparkOperation.FileType";
  private static final String ACCEPTING_FILENAMES = "FileInputSparkOperation.AcceptingFilenames";
  private static final String ACCEPTING_STEP_NAME = "FileInputSparkOperation.AcceptingStepName";
  private static final String ACCEPTING_FIELD = "FileInputSparkOperation.AcceptingField";
  private static final String ERROR_HANDLING_ENABLED = "FileInputSparkOperation.ErrorHandlingEnabled";
  private static final String HEADER_PRESENT = "FileInputSparkOperation.HeaderPresent";
  private static final String SEPARATOR = "FileInputSparkOperation.Separator";
  private static final String ENCODING = "FileInputSparkOperation.Encoding";
  private static final String ENCLOSURE = "FileInputSparkOperation.Enclosure";
  private static final String ESCAPE_CHARACTER = "FileInputSparkOperation.EscapeCharacter";
  private static final String INITIALIZATION_COMPLETED = "FileInputSparkOperation.InitializationCompleted";
  private static final String GETTING_FILE_INPUT_LIST = "FileInputSparkOperation.GettingFileInputList";
  private static final String RETRIEVED_FILES = "FileInputSparkOperation.RetrievedFiles";
  private static final String FILE_ENTRY = "FileInputSparkOperation.FileEntry";
  private static final String ERROR_RETRIEVING_FILES = "FileInputSparkOperation.ErrorRetrievingFiles";
  private static final String UNABLE_TO_RETRIEVE_FILES = "FileInputSparkOperation.UnableToRetrieveFiles";
  private static final String APPLYING_OPERATION = "FileInputSparkOperation.ApplyingOperation";
  private static final String APPLY_COMPLETED = "FileInputSparkOperation.ApplyCompleted";
  private static final String LOADING_CSV_FILES = "FileInputSparkOperation.LoadingCsvFiles";
  private static final String NO_SEPARATOR_ERROR = "FileInputSparkOperation.NoSeparatorError";
  private static final String CSV_CONFIG = "FileInputSparkOperation.CsvConfiguration";
  private static final String CSV_SEPARATOR = "FileInputSparkOperation.CsvSeparator";
  private static final String CSV_HEADER = "FileInputSparkOperation.CsvHeader";
  private static final String CSV_QUOTE = "FileInputSparkOperation.CsvQuote";
  private static final String CSV_ESCAPE = "FileInputSparkOperation.CsvEscape";
  private static final String SCHEMA_FIELDS = "FileInputSparkOperation.SchemaFields";
  private static final String USING_CHARSET = "FileInputSparkOperation.UsingCharset";
  private static final String CSV_READ_MODE = "FileInputSparkOperation.CsvReadMode";
  private static final String CREATING_CSV_READER = "FileInputSparkOperation.CreatingCsvReader";
  private static final String LOADED_CSV_DATASET = "FileInputSparkOperation.LoadedCsvDataset";
  private static final String DATASET_PARTITIONS = "FileInputSparkOperation.DatasetPartitions";
  private static final String UNABLE_TO_TRANSLATE_URIS = "FileInputSparkOperation.UnableToTranslateUris";
  private static final String APPLYING_FILTERS = "FileInputSparkOperation.ApplyingFilters";
  private static final String METRICS_CONFIGURED = "FileInputSparkOperation.MetricsConfigured";
  private static final String CREATING_CONVERTER_FUNCTION = "FileInputSparkOperation.CreatingConverterFunction";
  private static final String APPLYING_MAP_PARTITIONS = "FileInputSparkOperation.ApplyingMapPartitions";
  private static final String LOADING_FIXED_WIDTH_FILES = "FileInputSparkOperation.LoadingFixedWidthFiles";
  private static final String FIXED_WIDTH_CONFIG = "FileInputSparkOperation.FixedWidthConfiguration";
  private static final String FIXED_WIDTH_HEADER = "FileInputSparkOperation.FixedWidthHeader";
  private static final String FIXED_WIDTH_SEPARATOR = "FileInputSparkOperation.FixedWidthSeparator";
  private static final String FIXED_WIDTH_WHITESPACE = "FileInputSparkOperation.FixedWidthWhitespace";
  private static final String CREATING_FIXED_WIDTH_READER = "FileInputSparkOperation.CreatingFixedWidthReader";
  private static final String LOADED_FIXED_WIDTH_DATASET = "FileInputSparkOperation.LoadedFixedWidthDataset";
  private static final String CREATING_CONTENT_FUNCTION = "FileInputSparkOperation.CreatingContentFunction";
  private static final String STARTING_LOAD_ACTION = "FileInputSparkOperation.StartingLoadAction";
  private static final String USING_ACCEPTED_FILENAMES = "FileInputSparkOperation.UsingAcceptedFilenames";
  private static final String USING_CONFIGURED_FILES = "FileInputSparkOperation.UsingConfiguredFiles";
  private static final String ERROR_IN_LOAD_ACTION = "FileInputSparkOperation.ErrorInLoadAction";
  private static final String PROCESSING_FILES_TYPE = "FileInputSparkOperation.ProcessingFilesType";
  private static final String GETTING_ACCEPTED_FILENAMES = "FileInputSparkOperation.GettingAcceptedFilenames";
  private static final String ACCEPTING_FIELD_NAME = "FileInputSparkOperation.AcceptingFieldName";
  private static final String ACCEPTED_FILENAMES_COUNT = "FileInputSparkOperation.AcceptedFilenamesCount";
  private static final String APPLYING_FILTER_COUNT = "FileInputSparkOperation.ApplyingFilterCount";
  private static final String NO_FILTERS_TO_APPLY = "FileInputSparkOperation.NoFiltersToApply";
  private static final String BUILDING_FILTER_EXPRESSION = "FileInputSparkOperation.BuildingFilterExpression";
  private static final String PROCESSING_FILTER = "FileInputSparkOperation.ProcessingFilter";
  private static final String APPLYING_ERROR_HANDLING = "FileInputSparkOperation.ApplyingErrorHandling";
  private static final String ERROR_FIELDS_TO_PROCESS = "FileInputSparkOperation.ErrorFieldsToProcess";
  private static final String REMOVING_ERROR_FIELD = "FileInputSparkOperation.RemovingErrorField";
  private static final String LOADING_WITH_ERROR_HANDLING = "FileInputSparkOperation.LoadingWithErrorHandling";
  private static final String DATASET_NULL_ERROR = "FileInputSparkOperation.DatasetNullError";
  private static final String ADDING_ERROR_COLUMNS = "FileInputSparkOperation.AddingErrorColumns";
  private static final String ADDING_ERROR_COLUMN = "FileInputSparkOperation.AddingErrorColumn";
  private static final String ERROR_HANDLING_COMPLETED = "FileInputSparkOperation.ErrorHandlingCompleted";

  private static final String FAIL_FAST_MODE = "FAILFAST";
  private static final String DROP_MALFORMED_MODE = "DROPMALFORMED";
  private static final String CSV = "CSV";
  // For the load operation of read format requires "csv" not "org.apache.spark.csv"
  private static final String CSV_FORMAT = "csv";
  private static final String DELIMITER = "delimiter";
  private static final String HEADER = "header";
  private static final String QUOTE = "quote";
  private static final String ESCAPE = "escape";
  private static final String CHARSET = "charset";
  private static final String MODE = "mode";
  private static final String IGNORE_LEADING_WHITESPACE = "ignoreLeadingWhiteSpace";
  private static final String IGNORE_TRAILING_WHITESPACE = "ignoreTrailingWhiteSpace";
  private static final String SEP = "sep";


  private final transient TransMeta transMeta;
  private final transient JavaSparkContext sparkContext;

  private final transient TextFileInputMeta fileMeta;
  private final transient com.google.common.base.Supplier<String[]> fileListSupplier =
    Suppliers.memoize( this::getFileInputList );
  private MetricsAccumulator metricsAccumulator;

  /**
   * Default Constructor
   * <p>
   * Called by reflection in {@link SparkOperationFactory}
   */
  @SuppressWarnings( "unused" )
  public FileInputSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                  JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    this( operation, stepMeta, sparkContext );
  }

  FileInputSparkOperation( Operation operation, StepMeta stepMeta, JavaSparkContext sparkContext ) {
    super( operation );
    transMeta = stepMeta.getParentTransMeta();
    fileMeta = MetaHelper.getTypedStepMeta( stepMeta, TextFileInputMeta.class );
    this.sparkContext = sparkContext;

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, FILE_INPUT_CONFIG ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, STEP_NAME, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OPERATION_UUID, getUUID() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, FILE_TYPE, fileMeta.content.fileType ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, ACCEPTING_FILENAMES, fileMeta.isAcceptingFilenames() ) );
    if ( fileMeta.isAcceptingFilenames() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, ACCEPTING_STEP_NAME, fileMeta.getAcceptingStepName() ) );
      LOG.logRowlevel( BaseMessages.getString( PKG, ACCEPTING_FIELD, fileMeta.getAcceptingField() ) );
    }
    LOG.logRowlevel( BaseMessages.getString( PKG, ERROR_HANDLING_ENABLED, fileMeta.errorHandling.errorIgnored ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, HEADER_PRESENT, fileMeta.content.header ) );
    if ( fileMeta.content.separator != null ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, SEPARATOR, fileMeta.content.separator ) );
    }
    if ( fileMeta.content.encoding != null ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, ENCODING, fileMeta.content.encoding ) );
    }
    LOG.logRowlevel( BaseMessages.getString( PKG, ENCLOSURE, fileMeta.content.enclosure ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, ESCAPE_CHARACTER, fileMeta.content.escapeCharacter ) );

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );

  }

  @SuppressWarnings( "unused" ) public static SparkOperationFactory factory() {
    return new SparkOperationFactory( FileInputSparkOperation::new,
      FileInputConverterFunction::new,
      FileInputContentFunction::new );
  }

  private String[] getFileInputList() {
    LOG.logRowlevel( BaseMessages.getString( PKG, GETTING_FILE_INPUT_LIST, getId() ) );
    List<String> files = new ArrayList<>();

    try {
      files =
        FileInputResolver.getFiles(
          transMeta, fileMeta, sparkContext );
      LOG.logDebug( BaseMessages.getString( PKG, RETRIEVED_FILES, files.size() ) );
      for ( int i = 0; i < files.size(); i++ ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, FILE_ENTRY, (i+1), files.get(i) ) );
      }
    } catch ( FileSystemException e ) {
      LOG.logError( BaseMessages.getString( PKG, ERROR_RETRIEVING_FILES, e.getMessage() ), e );
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
      throw new SparkOperationException( BaseMessages.getString( PKG, UNABLE_TO_RETRIEVE_FILES ), e );
    }

    return files.toArray( new String[ files.size() ] );
  }

  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_OPERATION, getId() ) );
    this.metricsAccumulator = subscriber.getMetricsAccumulator();
    Supplier<Dataset<Row>> readAction = () -> this.loadDefaultAction( subscriber );
    CompletableFuture<Dataset<Row>> result =
      CompletableFuture.supplyAsync( readAction, subscriber::registerDriverAction );
    subscriber.setDatasetOutput( result );
    LOG.logRowlevel( BaseMessages.getString( PKG, APPLY_COMPLETED, getId() ) );
  }

  private Dataset<Row> loadDefaultActionCsv( String[] files, RowMetaInterface rowMeta ) {
    LOG.logDebug( BaseMessages.getString( PKG, LOADING_CSV_FILES, files.length ) );
    if ( fileMeta.content.separator == null || fileMeta.content.separator.isEmpty() ) {
      LOG.logError( BaseMessages.getString( PKG, NO_SEPARATOR_ERROR ) );
      throw new SparkEngineException( BaseMessages.getString( PKG, NO_SEPARATOR_DEFINED ) );
    }

    String substitutedSeparator = environmentSubstitute( fileMeta.content.separator );
    LOG.logRowlevel( BaseMessages.getString( PKG, CSV_CONFIG ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, CSV_SEPARATOR, substitutedSeparator ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, CSV_HEADER, fileMeta.content.header ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, CSV_QUOTE, fileMeta.content.enclosure ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, CSV_ESCAPE, fileMeta.content.escapeCharacter ) );

    StructType structTypeForRead = new StructTypeMapper( rowMeta ).schemaForRead();
    LOG.logRowlevel( BaseMessages.getString( PKG, SCHEMA_FIELDS, structTypeForRead.fields().length ) );

    SparkSession sparkSession = Util.getSparkSession();
    String charset = fileMeta.content.encoding == null ? Charset.defaultCharset().name() : fileMeta.content.encoding;
    LOG.logRowlevel( BaseMessages.getString( PKG, USING_CHARSET, charset ) );

    String mode = fileMeta.errorHandling.errorIgnored ? DROP_MALFORMED_MODE : FAIL_FAST_MODE;
    LOG.logRowlevel( BaseMessages.getString( PKG, CSV_READ_MODE, mode ) );
    
    // For csv options see https://spark.apache.org/docs/latest/api/java/org/apache/spark/sql/DataFrameWriter.html
    // csv(path)
    Dataset<Row> dataset = null;
    try {
      LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_CSV_READER ) );
      dataset = sparkSession.read()
        .format( CSV_FORMAT )
        .option( DELIMITER, substitutedSeparator )
        .option( HEADER, fileMeta.content.header )
        .option( QUOTE, fileMeta.content.enclosure )
        .option( ESCAPE, fileMeta.content.escapeCharacter )
        .option( CHARSET, charset )
        .option( MODE, mode )
        .schema( structTypeForRead )
        .load( FileUtil.translateUris( files, transMeta ) );
      LOG.logDebug( BaseMessages.getString( PKG, LOADED_CSV_DATASET ) );
      LOG.logRowlevel( BaseMessages.getString( PKG, DATASET_PARTITIONS, dataset.rdd().getNumPartitions() ) );
    } catch ( FileSystemException e ) {
      LOG.logError( BaseMessages.getString( PKG, UNABLE_TO_TRANSLATE_URIS, e.getMessage() ), e );
      throw new SparkEngineException( BaseMessages.getString( PKG, UNABLE_TO_TRANSLATE_URIS, e.getMessage() ), e );
    }

    // Filter dataset based on defined filters
    LOG.logRowlevel( BaseMessages.getString( PKG, APPLYING_FILTERS ) );
    dataset = applyFilter( dataset );

    // dataset.mapPartitions will give us good enough metrics
    metricsAccumulator.setCountRowIn( true );
    LOG.logRowlevel( BaseMessages.getString( PKG, METRICS_CONFIGURED ) );

    // Create the map function to go from Spark row of columns to Kettle row
    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_CONVERTER_FUNCTION ) );
    MapPartitionsFunction<Row, Row> mapFunction =
      new FileInputConverterFunction( operationUUID, transMeta.findStep( getId() ), metricsAccumulator )
        .asRegisteredFunction( fileMeta.getParentStepMeta().getStepID() ).toMapPartitionsFunction();

    // Run conversion from Spark row to Kettle row
    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_MAP_PARTITIONS ) );
    return dataset != null
      ? dataset.mapPartitions( mapFunction, Encoders.row( new StructTypeMapper( rowMeta ).schema() ) ) : null;
  }

  private Dataset<Row> loadDefaultActionFixedWidth( String[] files, RowMetaInterface rowMeta ) {
    // Use csv formater to handle header files and pass in non-sense delimiter/seperator such as
    // bell. Using "" or '/0' blows up spark.
    // For csv options see https://spark.apache.org/docs/latest/api/java/org/apache/spark/sql/DataFrameWriter.html
    // csv(path)
    LOG.logDebug( BaseMessages.getString( PKG, LOADING_FIXED_WIDTH_FILES, files.length ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, FIXED_WIDTH_CONFIG ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, FIXED_WIDTH_HEADER, fileMeta.hasHeader() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, FIXED_WIDTH_SEPARATOR ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, FIXED_WIDTH_WHITESPACE ) );

    Dataset<Row> dataset = null;
    try {
      LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_FIXED_WIDTH_READER ) );
      dataset = spark().read()
        .format( CSV_FORMAT )
        .option( HEADER, fileMeta.hasHeader() )
        .option( IGNORE_LEADING_WHITESPACE, false )
        .option( IGNORE_TRAILING_WHITESPACE, false )
        .option( SEP, "\u0007" )
        .load( FileUtil.translateUris( files, transMeta ) );
      LOG.logDebug( BaseMessages.getString( PKG, LOADED_FIXED_WIDTH_DATASET ) );
      LOG.logRowlevel( BaseMessages.getString( PKG, DATASET_PARTITIONS, dataset.rdd().getNumPartitions() ) );
    } catch ( FileSystemException e ) {
      LOG.logError( BaseMessages.getString( PKG, UNABLE_TO_TRANSLATE_URIS, e.getMessage() ), e );
      throw new SparkEngineException( BaseMessages.getString( PKG, UNABLE_TO_TRANSLATE_URIS, e.getMessage() ), e );
    }

    // Filter dataset based on defined filters
    LOG.logRowlevel( BaseMessages.getString( PKG, APPLYING_FILTERS ) );
    dataset = applyFilter( dataset );

    // dataset.mapPartitions will give us good enough metrics
    metricsAccumulator.setCountRowIn( true );
    LOG.logRowlevel( BaseMessages.getString( PKG, METRICS_CONFIGURED ) );

    // Create the map function to go from Spark row of type line to a Kettle row
    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_CONTENT_FUNCTION ) );
    MapPartitionsFunction<Row, Row> mapFunction =
      new FileInputContentFunction( operationUUID, transMeta.findStep( getId() ), metricsAccumulator )
        .asRegisteredFunction( fileMeta.getParentStepMeta().getStepID() ).toMapPartitionsFunction();

    // Run conversion from Spark row to Kettle row
    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_MAP_PARTITIONS ) );
    return dataset != null
      ? dataset.mapPartitions( mapFunction, Encoders.row( new StructTypeMapper( rowMeta ).schema() ) ) : null;
  }

  private Dataset<Row> loadDefaultAction( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_LOAD_ACTION, getId() ) );
    try {
      String[] files;

      if ( fileMeta.isAcceptingFilenames() ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, USING_ACCEPTED_FILENAMES ) );
        files = acceptedFilenames( subscriber );
      } else {
        LOG.logRowlevel( BaseMessages.getString( PKG, USING_CONFIGURED_FILES ) );
        files = fileListSupplier.get();
      }

      RowMetaInterface rowMeta = MetaHelper.getRowMeta( fileMeta.getParentStepMeta() );

      if ( fileMeta.errorHandling.errorIgnored ) {
        return applyErrorHandlingOnDataset( files, rowMeta );
      } else {
        return loadDefaultAction( files, rowMeta );
      }
    } catch ( Exception e ) {
      // something went wrong
      LOG.logError( BaseMessages.getString( PKG, ERROR_IN_LOAD_ACTION, e.getMessage() ), e );
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
    }
    return null;
  }

  private Dataset<Row> loadDefaultAction( String[] files, RowMetaInterface rowMeta ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, PROCESSING_FILES_TYPE, fileMeta.content.fileType ) );
    return ( CSV.equals( fileMeta.content.fileType ) )
      ? loadDefaultActionCsv( files, rowMeta ) : loadDefaultActionFixedWidth( files, rowMeta );
  }

  /**
   * This method will reach into the AcceptingStep and fetch a list of files to be read.
   *
   * @param subscriber
   * @return
   */
  private String[] acceptedFilenames( Subscriber subscriber ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, GETTING_ACCEPTED_FILENAMES, fileMeta.getAcceptingStepName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, ACCEPTING_FIELD_NAME, fileMeta.getAcceptingField() ) );
    RowMetaInterface rowMeta = MetaHelper.getRowMeta( transMeta, fileMeta.getAcceptingStepName() );
    int index = rowMeta.indexOfValue( fileMeta.getAcceptingField() );
    SparkOperation operation = subscriber.getDatasetInputs().keySet().stream().filter(
      op -> op.getId().equals( fileMeta.getAcceptingStepName() ) ).findFirst().get();
    List<Row> rows = subscriber.getDatasetInputs().get( operation ).collectAsList();
    List<String> results = new ArrayList<>();
    for ( Row row : rows ) {
      results.add( RowUtil.getObjects( row )[ index ].toString().trim() );
    }
    LOG.logDebug( BaseMessages.getString( PKG, ACCEPTED_FILENAMES_COUNT, results.size() ) );
    return results.toArray( new String[ rows.size() ] );
  }

  private String environmentSubstitute( String s ) {
    return transMeta.environmentSubstitute( s );
  }

  /**
   * This method will return a filtered dataset
   *
   * @param dataset
   * @return
   */
  private Dataset<Row> applyFilter( Dataset<Row> dataset ) {

    if ( dataset == null ) {
      return null;
    }

    TextFileFilter[] filters = fileMeta.getFilter();
    LOG.logRowlevel( BaseMessages.getString( PKG, APPLYING_FILTER_COUNT, filters.length ) );

    if ( filters.length == 0 ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, NO_FILTERS_TO_APPLY ) );
      return dataset;
    }

    Column expression = buildFilterExpression( dataset.columns(), filters );

    return expression != null ? dataset.filter( expression ) : dataset;
  }

  /**
   * This method builds a spark sql expression based on dataset columns and filters
   *
   * @param columnNames dataset columns
   * @param filters     filters to be applied
   * @return
   */
  @VisibleForTesting
  Column buildFilterExpression( String[] columnNames, TextFileFilter[] filters ) {

    LOG.logRowlevel( BaseMessages.getString( PKG, BUILDING_FILTER_EXPRESSION, filters.length, columnNames.length ) );
    Column negativeFilters = null;
    Column positiveFilters = null;

    for ( int i = 0; i < filters.length; i++ ) {
      if ( !StringUtils.isBlank( filters[ i ].getFilterString() ) ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, PROCESSING_FILTER, (i+1), filters[ i ].getFilterString(),
          filters[ i ].isFilterPositive() ) );
        if ( !filters[ i ].isFilterPositive() ) {
          negativeFilters = negativeFilters != null
            ? negativeFilters.and( buildColumnExpression( columnNames, filters[ i ] ) )
            : buildColumnExpression( columnNames, filters[ i ] );
        } else {
          positiveFilters = positiveFilters != null
            ? positiveFilters.or( buildColumnExpression( columnNames, filters[ i ] ) )
            : buildColumnExpression( columnNames, filters[ i ] );
        }
      }
    }

    return returnFilterExpression( negativeFilters, positiveFilters );
  }

  private Column buildColumnExpression( String[] columnNames, TextFileFilter filter ) {

    Column filterExpression = null;

    for ( String colName : columnNames ) {
      if ( filter.isFilterPositive() ) {
        if ( filterExpression == null ) {
          filterExpression = subStringExpression( filter, colName );
        } else {
          filterExpression = filterExpression.or( subStringExpression( filter, colName ) );
        }
      } else {
        if ( filterExpression == null ) {
          filterExpression = subStringExpression( filter, colName );
        } else {
          filterExpression = filterExpression.and( subStringExpression( filter, colName ) );
        }
      }
    }

    return filterExpression;
  }

  private Column subStringExpression( TextFileFilter filter, String colName ) {

    if ( filter.isFilterPositive() ) {
      if ( filter.getFilterPosition() > 0 ) {
        return col( colName ).substr( filter.getFilterPosition() + 1, filter.getFilterString().length() )
          .equalTo( filter.getFilterString() );
      } else {
        return col( colName ).equalTo( filter.getFilterString() );
      }
    } else {
      if ( filter.getFilterPosition() > 0 ) {
        return col( colName ).substr( filter.getFilterPosition() + 1, filter.getFilterString().length() )
          .notEqual( filter.getFilterString() );
      } else {
        return col( colName ).notEqual( filter.getFilterString() );
      }
    }
  }

  private Column returnFilterExpression( Column negativeFilters, Column positiveFilters ) {

    if ( negativeFilters != null ) {
      if ( positiveFilters != null ) {
        return negativeFilters.and( positiveFilters );
      } else {
        return negativeFilters;
      }
    } else {
      if ( positiveFilters != null ) {
        return positiveFilters;
      } else {
        return null;
      }
    }
  }

  private Dataset<Row> applyErrorHandlingOnDataset( String[] files, RowMetaInterface rowMeta ) {

    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_ERROR_HANDLING, files.length ) );
    List<String> fields = Arrays.asList( fileMeta.errorCountField, fileMeta.errorFieldsField, fileMeta.errorTextField );
    LOG.logRowlevel( BaseMessages.getString( PKG, ERROR_FIELDS_TO_PROCESS, fields ) );

    fields.forEach( field -> {
      if ( field != null && !field.isEmpty() ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, REMOVING_ERROR_FIELD, field ) );
      }
      removeValueMeta( rowMeta, field );
    });

    LOG.logDebug( BaseMessages.getString( PKG, LOADING_WITH_ERROR_HANDLING ) );
    Dataset<Row> dataset = loadDefaultAction( files, rowMeta );

    if ( dataset == null ) {
      LOG.logError( BaseMessages.getString( PKG, DATASET_NULL_ERROR ) );
      return null;
    }

    LOG.logDebug( BaseMessages.getString( PKG, ADDING_ERROR_COLUMNS ) );
    for ( String field : fields ) {
      if ( field != null && !field.isEmpty() ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, ADDING_ERROR_COLUMN, field ) );
        dataset = dataset.withColumn( field, lit( "null" ) );
      }
    }

    LOG.logDebug( BaseMessages.getString( PKG, ERROR_HANDLING_COMPLETED ) );
    return dataset;
  }

  private void removeValueMeta( RowMetaInterface rowMeta, String field ) {

    if ( field != null && !field.isEmpty() ) {
      try {
        rowMeta.removeValueMeta( field );
      } catch ( KettleValueException kve ) {
        OperationErrorEvent.sendEvent( sparkContext, getUUID(), kve );
      }
    }
  }
}

