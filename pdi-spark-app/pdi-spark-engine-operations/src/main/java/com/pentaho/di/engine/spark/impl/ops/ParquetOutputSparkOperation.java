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
import com.pentaho.di.engine.spark.annotations.DataFrameWriterTunable;
import com.pentaho.di.engine.spark.annotations.DatasetTunable;
import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.annotations.SparkTuningSetting;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.api.TypeMapper;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.FinalOperationEvent;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.functions.KettleToFormatRowFunction;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.engine.spark.impl.ops.util.DataFrameWriterTuner;
import com.pentaho.di.engine.spark.impl.ops.util.FileUtil;
import com.pentaho.di.engine.spark.impl.ops.util.SparkTuner;
import com.pentaho.di.engine.spark.impl.parquet.ParquetSetup;
import com.pentaho.di.engine.spark.impl.typehandling.ParquetTypeMapper;
import com.pentaho.di.engine.spark.spi.RegisteredMapPartitionsFunction;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.DataFrameWriter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.types.StructType;
import org.pentaho.big.data.kettle.plugins.formats.parquet.output.ParquetOutputMetaBase;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import java.util.Optional;
import java.util.Set;

@SuppressWarnings( "serial" )
@DatasetTunable
@DataFrameWriterTunable
@SparkOperationMapping( stepIds = { "ParquetOutput" } )
public class ParquetOutputSparkOperation extends BaseSparkOperation implements DataFrameWriterTuner {
  private static final Class<?> PKG = ParquetOutputSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( ParquetOutputSparkOperation.class );
  private static final String PARQUET_FORMAT = "parquet";
  private static final String COMPRESSION_OPT = "compression";

  // Message keys
  private static final String INITIALIZING_OPERATION = "ParquetOutputSparkOperation.InitializingOperation";
  private static final String TRANSMETA_CONFIGURED = "ParquetOutputSparkOperation.TransMetaConfigured";
  private static final String META_RETRIEVED = "ParquetOutputSparkOperation.MetaRetrieved";
  private static final String IS_FINAL_OPERATION = "ParquetOutputSparkOperation.IsFinalOperation";
  private static final String INITIALIZATION_COMPLETED = "ParquetOutputSparkOperation.InitializationCompleted";
  private static final String APPLYING_OPERATION = "ParquetOutputSparkOperation.ApplyingOperation";
  private static final String EXPECTED_OUTPUTS_COUNT = "ParquetOutputSparkOperation.ExpectedOutputsCount";
  private static final String INPUT_DATASET_RETRIEVED = "ParquetOutputSparkOperation.InputDatasetRetrieved";
  private static final String ADDING_DATASET_OUTPUT = "ParquetOutputSparkOperation.AddingDatasetOutput";
  private static final String REGISTERING_DRIVER_ACTION = "ParquetOutputSparkOperation.RegisteringDriverAction";
  private static final String APPLY_COMPLETED = "ParquetOutputSparkOperation.ApplyCompleted";
  private static final String STARTING_SAVE_ACTION = "ParquetOutputSparkOperation.StartingSaveAction";
  private static final String CREATING_TYPE_MAPPER = "ParquetOutputSparkOperation.CreatingTypeMapper";
  private static final String TYPE_MAPPER_CREATED = "ParquetOutputSparkOperation.TypeMapperCreated";
  private static final String SETTING_UP_PARAMETERS = "ParquetOutputSparkOperation.SettingUpParameters";
  private static final String CONVERTING_DATASET = "ParquetOutputSparkOperation.ConvertingDataset";
  private static final String CONVERSION_COMPLETED = "ParquetOutputSparkOperation.ConversionCompleted";
  private static final String CREATING_WRITER = "ParquetOutputSparkOperation.CreatingWriter";
  private static final String SETTING_COMPRESSION = "ParquetOutputSparkOperation.SettingCompression";
  private static final String SETTING_SAVE_MODE = "ParquetOutputSparkOperation.SettingSaveMode";
  private static final String APPLYING_WRITER_TUNING = "ParquetOutputSparkOperation.ApplyingWriterTuning";
  private static final String WRITING_FILE = "ParquetOutputSparkOperation.WritingFile";
  private static final String FILE_SAVED_SUCCESSFULLY = "ParquetOutputSparkOperation.FileSavedSuccessfully";
  private static final String SENDING_FINAL_EVENT = "ParquetOutputSparkOperation.SendingFinalEvent";
  private static final String ERROR_DURING_SAVE = "ParquetOutputSparkOperation.ErrorDuringSave";
  private static final String CONFIGURING_PARAMETERS = "ParquetOutputSparkOperation.ConfiguringParameters";
  private static final String SETTING_DICTIONARY_ENABLED = "ParquetOutputSparkOperation.SettingDictionaryEnabled";
  private static final String SETTING_PAGE_SIZE = "ParquetOutputSparkOperation.SettingPageSize";
  private static final String SETTING_DICT_PAGE_SIZE = "ParquetOutputSparkOperation.SettingDictPageSize";
  private static final String SETTING_BLOCK_SIZE = "ParquetOutputSparkOperation.SettingBlockSize";
  private static final String SETTING_PARQUET_VERSION = "ParquetOutputSparkOperation.SettingParquetVersion";
  private static final String PARAMETERS_CONFIGURED = "ParquetOutputSparkOperation.ParametersConfigured";
  private static final String CONVERTING_DATASET_FOR_STEP = "ParquetOutputSparkOperation.ConvertingDatasetForStep";
  private static final String DATASET_CONVERSION_COMPLETED = "ParquetOutputSparkOperation.DatasetConversionCompleted";

  private final transient TransMeta transMeta;
  private final transient ParquetOutputMetaBase fileMeta;
  private final transient JavaSparkContext sparkContext;
  private final transient ParquetOutputMetaBase outputMeta;

  private final boolean isFinalOperation;

  // Spark Tuning
  protected FunctionLogger operationLogger = FunctionLogger.empty();

  @SparkTuningSetting( key = "write.partitionBy.columns", type = String.class )
  protected String writerRepartitionColumns;

  @SuppressWarnings( "unused" )
  public ParquetOutputSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                      JavaSparkContext sparkContext, ExecutionContext executionContext ) {

    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    transMeta = stepMeta.getParentTransMeta();
    LOG.logRowlevel( BaseMessages.getString( PKG, TRANSMETA_CONFIGURED, transMeta.getName() ) );

    outputMeta = (ParquetOutputMetaBase) ( stepMeta.getStepMetaInterface() );
    fileMeta = MetaHelper.getTypedStepMeta( stepMeta, ParquetOutputMetaBase.class );
    LOG.logRowlevel( BaseMessages.getString( PKG, META_RETRIEVED, stepMeta.getName() ) );

    this.sparkContext = sparkContext;
    this.isFinalOperation = operation.getHopsOut() == null || operation.getHopsOut().isEmpty();
    LOG.logRowlevel( BaseMessages.getString( PKG, IS_FINAL_OPERATION, isFinalOperation ) );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }


  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( ParquetOutputSparkOperation::new, KettleToFormatRowFunction::new );
  }

  @Override
  public String getWriterRepartitionColumns() {
    return writerRepartitionColumns;
  }

  @Override
  public void logTuningMessage( String message, Object... params ) {
    operationLogger.basic( BaseMessages.getString( this.getClass(), message, params ) );
  }

  @Override
  public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_OPERATION, getId() ) );

    Set<SparkOperation> expectedOutputs = subscriber.getExpectedOutputs();
    LOG.logRowlevel( BaseMessages.getString( PKG, EXPECTED_OUTPUTS_COUNT, expectedOutputs.size() ) );

    final MetricsAccumulator metricsAccumulator = subscriber.getMetricsAccumulator();
    operationLogger = Util.getOperationLogger( subscriber );

    final Dataset<Row> rdd = subscriber.getDatasetInput().orElseGet( this::emptyDataset );
    LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_DATASET_RETRIEVED ) );

    // Forward output only if expected, to avoid extra work counting rows
    expectedOutputs.forEach( output -> {
      LOG.logRowlevel( BaseMessages.getString( PKG, ADDING_DATASET_OUTPUT, output.getId() ) );
      subscriber.addDatasetOutput( output, rdd );
    } );

    LOG.logDebug( BaseMessages.getString( PKG, REGISTERING_DRIVER_ACTION ) );
    subscriber.registerDriverAction( () -> saveDefaultAction( subscriber, rdd, metricsAccumulator ) );
    LOG.logDebug( BaseMessages.getString( PKG, APPLY_COMPLETED, getId() ) );
  }


  /**
   * The default action converts Kettle Rows to Spark Rows using kettle content logic, then uses Spark's Dataset write.
   */
  @VisibleForTesting
  protected void saveDefaultAction( Subscriber subscriber, Dataset<Row> rdd, MetricsAccumulator metricsAccumulator ) {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_SAVE_ACTION, getId() ) );

    try {
      LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_TYPE_MAPPER ) );
      TypeMapper<StructType> parquetTypeMapper =
        new ParquetTypeMapper( MetaHelper.getRowMeta( fileMeta.getParentStepMeta() ),
          outputMeta.getOutputFields(), true );
      LOG.logRowlevel( BaseMessages.getString( PKG, TYPE_MAPPER_CREATED ) );

      LOG.logRowlevel( BaseMessages.getString( PKG, SETTING_UP_PARAMETERS ) );
      setupParquetParams();

      LOG.logRowlevel( BaseMessages.getString( PKG, CONVERTING_DATASET ) );
      Dataset<org.apache.spark.sql.Row> rowDataset =
        SparkTuner.applyRepartitioning( subscriber, fileMeta.getParentStepMeta(),
          convert( parquetTypeMapper, rdd, metricsAccumulator, fileMeta.getParentStepMeta().getStepID() ) );
      LOG.logRowlevel( BaseMessages.getString( PKG, CONVERSION_COMPLETED ) );

      LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_WRITER, PARQUET_FORMAT ) );
      DataFrameWriter<org.apache.spark.sql.Row> writer = rowDataset.write().format( PARQUET_FORMAT );

      if ( fileMeta.compressionType != null ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, SETTING_COMPRESSION, fileMeta.getCompressionType() ) );
        writer.option( COMPRESSION_OPT, fileMeta.getCompressionType() );
      }

      SaveMode saveMode = fileMeta.overrideOutput ? SaveMode.Overwrite : SaveMode.ErrorIfExists;
      LOG.logRowlevel( BaseMessages.getString( PKG, SETTING_SAVE_MODE, saveMode ) );
      writer.mode( saveMode );

      LOG.logRowlevel( BaseMessages.getString( PKG, APPLYING_WRITER_TUNING ) );
      applyWriterTuning( writer );

      String filename = fileMeta.getFilename();
      fileMeta.setFilename( filename );
      String outputPath = FileUtil.translateUri( fileMeta.constructOutputFilename(), transMeta );
      LOG.logDebug( BaseMessages.getString( PKG, WRITING_FILE, outputPath ) );

      writer.save( outputPath );
      LOG.logDebug( BaseMessages.getString( PKG, FILE_SAVED_SUCCESSFULLY ) );

      if ( isFinalOperation ) {
        LOG.logDebug( BaseMessages.getString( PKG, SENDING_FINAL_EVENT ) );
        FinalOperationEvent.sendEvent( sparkContext, getUUID() );
      }
    } catch ( Exception e ) {
      LOG.logError( BaseMessages.getString( PKG, ERROR_DURING_SAVE, e.getMessage() ), e );
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
    }
  }


  protected void setupParquetParams() {
    LOG.logRowlevel( BaseMessages.getString( PKG, CONFIGURING_PARAMETERS ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, SETTING_DICTIONARY_ENABLED, fileMeta.enableDictionary ) );
    ParquetSetup.enableDictionary( sparkContext.hadoopConfiguration(), fileMeta.enableDictionary );

    int pageSize = fileMeta.getDataPageSize( transMeta.getParentVariableSpace() );
    LOG.logRowlevel( BaseMessages.getString( PKG, SETTING_PAGE_SIZE, pageSize ) );
    ParquetSetup.setPageSize( sparkContext.hadoopConfiguration(), pageSize );

    int dictPageSize = fileMeta.getDictPageSize( transMeta.getParentVariableSpace() );
    LOG.logRowlevel( BaseMessages.getString( PKG, SETTING_DICT_PAGE_SIZE, dictPageSize ) );
    ParquetSetup.getDictionaryPageSize( sparkContext.hadoopConfiguration(), dictPageSize );

    int blockSize = fileMeta.getRowGroupSize( transMeta.getParentVariableSpace() );
    LOG.logRowlevel( BaseMessages.getString( PKG, SETTING_BLOCK_SIZE, blockSize ) );
    ParquetSetup.setBlockSize( sparkContext.hadoopConfiguration(), blockSize );

    ParquetOutputMetaBase.ParquetVersion parquetVersion = fileMeta.getParquetVersion( transMeta.getParentVariableSpace() );
    LOG.logRowlevel( BaseMessages.getString( PKG, SETTING_PARQUET_VERSION, String.valueOf( parquetVersion ) ) );
    ParquetSetup.setParquetVersion( sparkContext.hadoopConfiguration(), parquetVersion );

    LOG.logRowlevel( BaseMessages.getString( PKG, PARAMETERS_CONFIGURED ) );
  }


  public Dataset<Row> convert( TypeMapper<StructType> mapper,
                               Dataset<Row> input,
                               MetricsAccumulator metricsAccumulator,
                               String stepId ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, CONVERTING_DATASET_FOR_STEP, stepId ) );

    RegisteredMapPartitionsFunction<Row, Row> function =
      new KettleToFormatRowFunction( operationUUID, metricsAccumulator, mapper )
        .asMapPartitionsFunction( stepId );

    Dataset<Row> result = input.mapPartitions( function, Encoders.row( mapper.schema() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, DATASET_CONVERSION_COMPLETED ) );

    return result;
  }
}
