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
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.FinalOperationEvent;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.functions.KettleToFormatRowFunction;
import com.pentaho.di.engine.spark.impl.functions.KettleToSparkRowFunction;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.engine.spark.impl.ops.util.DataFrameWriterTuner;
import com.pentaho.di.engine.spark.impl.ops.util.FileUtil;
import com.pentaho.di.engine.spark.impl.typehandling.AvroSpec;
import com.pentaho.di.engine.spark.impl.typehandling.AvroTypeMapper;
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
import org.apache.spark.sql.SparkSession;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.avro.output.AvroOutputMetaBase;

import java.util.Optional;
import java.util.Set;

@DatasetTunable
@DataFrameWriterTunable
@SparkOperationMapping( stepIds = { "AvroOutput" } )
public class AvroOutputSparkOperation extends BaseSparkOperation implements DataFrameWriterTuner {

  private static final Class<?> PKG = AvroOutputSparkOperation.class;
  private static final String AVRO_COMPRESSION_CODEC = "spark.sql.avro.compression.codec";
  private static final String AVRO_FORMAT = "avro";
  private static final String RECORD_NAMESPACE = "recordNamespace";
  private static final String RECORD_NAME = "recordName";
  private static final String UNCOMPRESSED_COMPRESS_OPTION = "uncompressed";

  // Message keys
  private static final String INITIALIZING_OPERATION = "AvroOutputSparkOperation.InitializingOperation";
  private static final String FINAL_OPERATION = "AvroOutputSparkOperation.FinalOperation";
  private static final String COMPRESSION_TYPE = "AvroOutputSparkOperation.CompressionType";
  private static final String OVERRIDE_OUTPUT = "AvroOutputSparkOperation.OverrideOutput";
  private static final String OPERATION_UUID = "AvroOutputSparkOperation.OperationUUID";
  private static final String STARTING_APPLY = "AvroOutputSparkOperation.StartingApply";
  private static final String EXPECTED_OUTPUTS_COUNT = "AvroOutputSparkOperation.ExpectedOutputsCount";
  private static final String METRICS_ACCUMULATOR_INITIALIZED = "AvroOutputSparkOperation.MetricsAccumulatorInitialized";
  private static final String INPUT_DATASET_OBTAINED = "AvroOutputSparkOperation.InputDatasetObtained";
  private static final String ADDING_DATASET_OUTPUT = "AvroOutputSparkOperation.AddingDatasetOutput";
  private static final String REGISTERING_DRIVER_ACTION = "AvroOutputSparkOperation.RegisteringDriverAction";
  private static final String APPLY_COMPLETED = "AvroOutputSparkOperation.ApplyCompleted";
  private static final String STARTING_SAVE_ACTION = "AvroOutputSparkOperation.StartingSaveAction";
  private static final String CONVERTING_DATASET = "AvroOutputSparkOperation.ConvertingDataset";
  private static final String CONVERSION_COMPLETED = "AvroOutputSparkOperation.ConversionCompleted";
  private static final String APPLYING_COMPRESSION = "AvroOutputSparkOperation.ApplyingCompression";
  private static final String COMPRESSION_CODEC_SET = "AvroOutputSparkOperation.CompressionCodecSet";
  private static final String OUTPUT_FILENAME_RESOLVED = "AvroOutputSparkOperation.OutputFilenameResolved";
  private static final String DATAFRAME_WRITER_CONFIGURED = "AvroOutputSparkOperation.DataFrameWriterConfigured";
  private static final String SAVE_MODE_OVERWRITE = "AvroOutputSparkOperation.SaveModeOverwrite";
  private static final String SAVE_MODE_ERROR_IF_EXISTS = "AvroOutputSparkOperation.SaveModeErrorIfExists";
  private static final String RECORD_NAMESPACE_SET = "AvroOutputSparkOperation.RecordNamespaceSet";
  private static final String RECORD_NAME_SET = "AvroOutputSparkOperation.RecordNameSet";
  private static final String APPLYING_WRITER_TUNING = "AvroOutputSparkOperation.ApplyingWriterTuning";
  private static final String SAVING_DATASET = "AvroOutputSparkOperation.SavingDataset";
  private static final String DATASET_SAVED = "AvroOutputSparkOperation.DatasetSaved";
  private static final String SENDING_FINAL_EVENT = "AvroOutputSparkOperation.SendingFinalEvent";
  private static final String SAVE_ACTION_COMPLETED = "AvroOutputSparkOperation.SaveActionCompleted";
  private static final String ERROR_DURING_SAVE = "AvroOutputSparkOperation.ErrorDuringSave";
  private static final String SENDING_ERROR_EVENT = "AvroOutputSparkOperation.SendingErrorEvent";
  private static final String STARTING_CONVERSION = "AvroOutputSparkOperation.StartingConversion";
  private static final String TYPE_MAPPER_CREATED = "AvroOutputSparkOperation.TypeMapperCreated";
  private static final String TYPE_MAPPER_SCHEMA = "AvroOutputSparkOperation.TypeMapperSchema";
  private static final String CREATED_ROW_FUNCTION = "AvroOutputSparkOperation.CreatedRowFunction";
  private static final String CONVERSION_COMPLETED_SUCCESS = "AvroOutputSparkOperation.ConversionCompletedSuccess";

  private final TransMeta transMeta;
  private final AvroOutputMetaBase avroOutputMetaBase;
  private final JavaSparkContext sparkContext;

  private final boolean isFinalOperation;
  // Spark Tuning
  protected FunctionLogger operationLogger = FunctionLogger.empty();

  private final LogChannelInterface logChannel = new LogChannel( AvroOutputSparkOperation.class );
  @SparkTuningSetting( key = "write.partitionBy.columns", type = String.class )
  protected String writerRepartitionColumns;
  private MetricsAccumulator metricsAccumulator = MetricsAccumulator.empty();

  @SuppressWarnings( "unused" )
  public AvroOutputSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                   JavaSparkContext sparkContext, ExecutionContext executionContext ) {

    super( operation );
    transMeta = stepMeta.getParentTransMeta();
    avroOutputMetaBase = MetaHelper.getTypedStepMeta( stepMeta, AvroOutputMetaBase.class );
    this.sparkContext = sparkContext;
    this.isFinalOperation = operation.getHopsOut() == null || operation.getHopsOut().isEmpty();

    logChannel.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, stepMeta.getName() ) );
    logChannel.logDebug( BaseMessages.getString( PKG, FINAL_OPERATION, isFinalOperation ) );
    logChannel.logDebug( BaseMessages.getString( PKG, COMPRESSION_TYPE, avroOutputMetaBase.getCompressionType() ) );
    logChannel.logDebug( BaseMessages.getString( PKG, OVERRIDE_OUTPUT, avroOutputMetaBase.isOverrideOutput() ) );
    logChannel.logRowlevel( BaseMessages.getString( PKG, OPERATION_UUID, getUUID() ) );
  }

  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( AvroOutputSparkOperation::new, KettleToFormatRowFunction::new,
      KettleToSparkRowFunction::new );
  }

  @Override
  public String getWriterRepartitionColumns() {
    return writerRepartitionColumns;
  }

  @Override
  public void logTuningMessage( String message, Object... params ) {
    operationLogger.basic( BaseMessages.getString( this.getClass(), message, params ) );
  }

  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  @Override public void apply( Subscriber subscriber ) {
    logChannel.logDebug( BaseMessages.getString( PKG, STARTING_APPLY, getUUID() ) );

    Set<SparkOperation> expectedOutputs = subscriber.getExpectedOutputs();
    metricsAccumulator = subscriber.getMetricsAccumulator();
    operationLogger = Util.getOperationLogger( subscriber );

    logChannel.logDebug( BaseMessages.getString( PKG, EXPECTED_OUTPUTS_COUNT, expectedOutputs.size() ) );
    logChannel.logRowlevel( BaseMessages.getString( PKG, METRICS_ACCUMULATOR_INITIALIZED, metricsAccumulator != null ) );

    Dataset<Row> inputDs = subscriber.getDatasetInput().orElseGet( this::emptyDataset );
    logChannel.logDebug( BaseMessages.getString( PKG, INPUT_DATASET_OBTAINED ) );

    // Forward output only if expected, to avoid extra work counting rows
    expectedOutputs.forEach( output -> {
      logChannel.logRowlevel( BaseMessages.getString( PKG, ADDING_DATASET_OUTPUT, output.getUUID() ) );
      subscriber.addDatasetOutput( output, inputDs );
    });

    logChannel.logDebug( BaseMessages.getString( PKG, REGISTERING_DRIVER_ACTION ) );
    subscriber.registerDriverAction( () -> saveDefaultAction( inputDs ) );

    logChannel.logDebug( BaseMessages.getString( PKG, APPLY_COMPLETED ) );
  }

  /**
   * The default action converts Rows to Strings using kettle content logic, then uses Spark's .saveAsTextFile().
   */
  @VisibleForTesting
  protected void saveDefaultAction( Dataset<Row> dataset ) {

    logChannel.logDebug( BaseMessages.getString( PKG, STARTING_SAVE_ACTION, getUUID() ) );

    try {
      logChannel.logDebug( BaseMessages.getString( PKG, CONVERTING_DATASET ) );
      Dataset<Row> rowDataset = convert( dataset );
      logChannel.logDebug( BaseMessages.getString( PKG, CONVERSION_COMPLETED ) );

      String compressionType = avroOutputMetaBase.getCompressionType();
      logChannel.logDebug( BaseMessages.getString( PKG, APPLYING_COMPRESSION, compressionType ) );

      // Scenario to check for no compression. Spark Avro uses "uncompressed" to indicate no compression
      if ( compressionType == null || compressionType.isEmpty()
        || compressionType.equalsIgnoreCase( AvroOutputMetaBase.CompressionType.NONE.toString() ) ) {
        compressionType = UNCOMPRESSED_COMPRESS_OPTION;
      }
      SparkSession.builder().getOrCreate().sqlContext().setConf( AVRO_COMPRESSION_CODEC, compressionType );
      logChannel.logDebug( BaseMessages.getString( PKG, COMPRESSION_CODEC_SET, compressionType ) );

      String filename = avroOutputMetaBase.getFilename();
      logChannel.logDebug( BaseMessages.getString( PKG, OUTPUT_FILENAME_RESOLVED, filename ) );

      DataFrameWriter<org.apache.spark.sql.Row> writer = rowDataset.write().format( AVRO_FORMAT );
      logChannel.logDebug( BaseMessages.getString( PKG, DATAFRAME_WRITER_CONFIGURED, AVRO_FORMAT ) );

      if ( avroOutputMetaBase.isOverrideOutput() ) {
        writer.mode( SaveMode.Overwrite );
        logChannel.logDebug( BaseMessages.getString( PKG, SAVE_MODE_OVERWRITE ) );
      } else {
        writer.mode( SaveMode.ErrorIfExists );
        logChannel.logDebug( BaseMessages.getString( PKG, SAVE_MODE_ERROR_IF_EXISTS ) );
      }

      if ( avroOutputMetaBase.getNamespace() != null ) {
        writer.option( RECORD_NAMESPACE, avroOutputMetaBase.getNamespace() );
        logChannel.logDebug( BaseMessages.getString( PKG, RECORD_NAMESPACE_SET, avroOutputMetaBase.getNamespace() ) );
      }

      if ( avroOutputMetaBase.getRecordName() != null ) {
        writer.option( RECORD_NAME, avroOutputMetaBase.getRecordName() );
        logChannel.logDebug( BaseMessages.getString( PKG, RECORD_NAME_SET, avroOutputMetaBase.getRecordName() ) );
      }

      logChannel.logDebug( BaseMessages.getString( PKG, APPLYING_WRITER_TUNING ) );
      applyWriterTuning( writer );

      String outputPath = FileUtil.translateUri( avroOutputMetaBase.constructOutputFilename( filename ), transMeta );
      logChannel.logDebug( BaseMessages.getString( PKG, SAVING_DATASET, outputPath ) );

      writer.save( outputPath );
      logChannel.logDebug( BaseMessages.getString( PKG, DATASET_SAVED, outputPath ) );

      if ( isFinalOperation ) {
        logChannel.logDebug( BaseMessages.getString( PKG, SENDING_FINAL_EVENT, getUUID() ) );
        FinalOperationEvent.sendEvent( sparkContext, getUUID() );
      }

      logChannel.logDebug( BaseMessages.getString( PKG, SAVE_ACTION_COMPLETED ) );
    } catch ( Exception e ) {
      logChannel.logError( BaseMessages.getString( PKG, ERROR_DURING_SAVE, e.getMessage() ), e );
      logChannel.logError( BaseMessages.getString( PKG, SENDING_ERROR_EVENT, getUUID() ) );
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
    }
  }

  private Dataset<org.apache.spark.sql.Row> convert( Dataset<Row> input ) {

    logChannel.logDebug( BaseMessages.getString( PKG, STARTING_CONVERSION, getUUID() ) );

    final AvroTypeMapper typeMapper =
      new AvroTypeMapper( MetaHelper.getRowMeta( avroOutputMetaBase.getParentStepMeta() ),
        avroOutputMetaBase.getOutputFields(), true, AvroSpec.DataType.class );

    logChannel.logDebug( BaseMessages.getString( PKG, TYPE_MAPPER_CREATED,
      avroOutputMetaBase.getOutputFields() != null ? avroOutputMetaBase.getOutputFields().size() : 0 ) );
    logChannel.logRowlevel( BaseMessages.getString( PKG, TYPE_MAPPER_SCHEMA, typeMapper.schema() ) );

    RegisteredMapPartitionsFunction<Row, Row> function =
      new KettleToFormatRowFunction( operationUUID, metricsAccumulator, typeMapper )
        .asMapPartitionsFunction( avroOutputMetaBase.getParentStepMeta().getStepID() );

    logChannel.logDebug( BaseMessages.getString( PKG, CREATED_ROW_FUNCTION,
      avroOutputMetaBase.getParentStepMeta().getStepID() ) );

    Dataset<org.apache.spark.sql.Row> result = input.mapPartitions( function, Encoders.row( typeMapper.schema() ) );
    logChannel.logDebug( BaseMessages.getString( PKG, CONVERSION_COMPLETED_SUCCESS ) );

    return result;
  }
}
