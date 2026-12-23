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
import com.pentaho.di.engine.spark.impl.typehandling.OrcSpec;
import com.pentaho.di.engine.spark.impl.typehandling.OrcTypeMapper;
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
import org.pentaho.big.data.kettle.plugins.formats.orc.output.OrcOutputMetaBase;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;

import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;

@DatasetTunable
@DataFrameWriterTunable
@SparkOperationMapping( stepIds = { "OrcOutput" } )
public class OrcOutputSparkOperation extends BaseSparkOperation implements DataFrameWriterTuner {

  private static final long serialVersionUID = 1L;
  private static final Class<?> PKG = OrcOutputSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( OrcOutputSparkOperation.class );

  // Message keys
  private static final String INITIALIZING_OPERATION = "OrcOutputSparkOperation.InitializingOperation";
  private static final String ORC_OUTPUT_CONFIGURED = "OrcOutputSparkOperation.OrcOutputConfigured";
  private static final String OUTPUT_FILENAME = "OrcOutputSparkOperation.OutputFilename";
  private static final String OUTPUT_FIELDS_COUNT = "OrcOutputSparkOperation.OutputFieldsCount";
  private static final String COMPRESSION_TYPE = "OrcOutputSparkOperation.CompressionType";
  private static final String OVERRIDE_OUTPUT = "OrcOutputSparkOperation.OverrideOutput";
  private static final String IS_FINAL_OPERATION = "OrcOutputSparkOperation.IsFinalOperation";
  private static final String STRIPE_SIZE = "OrcOutputSparkOperation.StripeSize";
  private static final String COMPRESS_SIZE = "OrcOutputSparkOperation.CompressSize";
  private static final String ROW_INDEX_STRIDE = "OrcOutputSparkOperation.RowIndexStride";
  private static final String INITIALIZATION_COMPLETED = "OrcOutputSparkOperation.InitializationCompleted";
  private static final String APPLYING_OPERATION = "OrcOutputSparkOperation.ApplyingOperation";
  private static final String EXPECTED_OUTPUTS_COUNT = "OrcOutputSparkOperation.ExpectedOutputsCount";
  private static final String METRICS_ACCUMULATOR_CONFIGURED = "OrcOutputSparkOperation.MetricsAccumulatorConfigured";
  private static final String INPUT_DATASET_OBTAINED = "OrcOutputSparkOperation.InputDatasetObtained";
  private static final String DATASET_OUTPUT_FORWARDED = "OrcOutputSparkOperation.DatasetOutputForwarded";
  private static final String APPLY_COMPLETED = "OrcOutputSparkOperation.ApplyCompleted";
  private static final String STARTING_SAVE_OPERATION = "OrcOutputSparkOperation.StartingSaveOperation";
  private static final String CONVERTING_DATASET = "OrcOutputSparkOperation.ConvertingDataset";
  private static final String DATASET_CONVERSION_COMPLETED = "OrcOutputSparkOperation.DatasetConversionCompleted";
  private static final String DATAFRAME_WRITER_CREATED = "OrcOutputSparkOperation.DataFrameWriterCreated";
  private static final String SAVE_MODE_OVERWRITE = "OrcOutputSparkOperation.SaveModeOverwrite";
  private static final String SAVE_MODE_ERROR_IF_EXISTS = "OrcOutputSparkOperation.SaveModeErrorIfExists";
  private static final String COMPRESSION_SET = "OrcOutputSparkOperation.CompressionSet";
  private static final String ORC_OPTIONS_CONFIGURED = "OrcOutputSparkOperation.OrcOptionsConfigured";
  private static final String WRITER_TUNING_APPLIED = "OrcOutputSparkOperation.WriterTuningApplied";
  private static final String WRITING_OUTPUT = "OrcOutputSparkOperation.WritingOutput";
  private static final String SAVE_COMPLETED_SUCCESSFULLY = "OrcOutputSparkOperation.SaveCompletedSuccessfully";
  private static final String OUTPUT_LOCATION = "OrcOutputSparkOperation.OutputLocation";
  private static final String SENDING_FINAL_EVENT = "OrcOutputSparkOperation.SendingFinalEvent";
  private static final String ERROR_SAVING_OUTPUT = "OrcOutputSparkOperation.ErrorSavingOutput";
  private static final String EXCEPTION_TYPE = "OrcOutputSparkOperation.ExceptionType";
  private static final String CAUSED_BY = "OrcOutputSparkOperation.CausedBy";
  private static final String OUTPUT_FILENAME_WAS = "OrcOutputSparkOperation.OutputFilenameWas";
  private static final String CREATING_TYPE_MAPPER = "OrcOutputSparkOperation.CreatingTypeMapper";
  private static final String TYPE_MAPPER_CREATED = "OrcOutputSparkOperation.TypeMapperCreated";
  private static final String OUTPUT_FIELD = "OrcOutputSparkOperation.OutputField";
  private static final String CREATING_ROW_FUNCTION = "OrcOutputSparkOperation.CreatingRowFunction";
  private static final String APPLYING_ROW_FUNCTION = "OrcOutputSparkOperation.ApplyingRowFunction";
  private static final String CONVERSION_TO_ORC_COMPLETED = "OrcOutputSparkOperation.ConversionToOrcCompleted";

  /**
   * high level compression
   *
   * @see <a href ="https://orc.apache.org/api/orc-core/org/apache/orc/CompressionKind.html"> Supported configuration</a>
   */
  private static final String ORC_COMPRESS = "orc.compress";
  /**
   * compression chunk size
   *
   * @see <a href ="https://orc.apache.org/docs/hive-config.html"> Supported configuration</a>
   */
  private static final String ORC_COMPRESS_SIZE = "orc.compress.size";
  /**
   * memory buffer in bytes for writing
   *
   * @see <a href ="https://orc.apache.org/docs/hive-config.html"> Supported configuration</a>
   */
  private static final String ORC_STRIPE_SIZE = "orc.stripe.size";

  /**
   * number of rows between index entries
   *
   * @see <a href ="https://orc.apache.org/docs/hive-config.html"> Supported configuration</a>
   */
  private static final String ORC_ROW_INDEX_STRIDE = "orc.row.index.stride";

  private static final String ORC_FORMAT = "orc";

  private final TransMeta transMeta;
  private final OrcOutputMetaBase orcOutputMetaBase;
  private final JavaSparkContext sparkContext;

  private final boolean isFinalOperation;
  // Spark Tuning
  protected FunctionLogger operationLogger = FunctionLogger.empty();
  @SparkTuningSetting( key = "write.partitionBy.columns", type = String.class )
  protected String writerRepartitionColumns;
  private MetricsAccumulator metricsAccumulator = MetricsAccumulator.empty();

  public OrcOutputSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                  JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    transMeta = stepMeta.getParentTransMeta();
    orcOutputMetaBase = MetaHelper.getTypedStepMeta( stepMeta, OrcOutputMetaBase.class );
    this.sparkContext = sparkContext;
    this.isFinalOperation = operation.getHopsOut() == null || operation.getHopsOut().isEmpty();

    LOG.logRowlevel( BaseMessages.getString( PKG, ORC_OUTPUT_CONFIGURED ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OUTPUT_FILENAME,
      orcOutputMetaBase.getFilename() != null ? orcOutputMetaBase.getFilename() : "N/A" ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OUTPUT_FIELDS_COUNT,
      orcOutputMetaBase.getOutputFields() != null ? orcOutputMetaBase.getOutputFields().size() : 0 ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, COMPRESSION_TYPE, orcOutputMetaBase.getCompressionType() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OVERRIDE_OUTPUT, orcOutputMetaBase.isOverrideOutput() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, IS_FINAL_OPERATION, isFinalOperation ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, STRIPE_SIZE, orcOutputMetaBase.getStripeSize() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, COMPRESS_SIZE, orcOutputMetaBase.getCompressSize() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, ROW_INDEX_STRIDE, orcOutputMetaBase.getRowsBetweenEntries() ) );

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }


  @VisibleForTesting
  protected OrcOutputSparkOperation( Operation operation, StepMeta stepMeta, JavaSparkContext sparkContext,
                                     ExecutionContext executionContext,
                                     Map<String, Consumer<Dataset<Row>>> fileActionMap ) {
    this( operation, null, stepMeta, sparkContext, executionContext );
  }

  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( OrcOutputSparkOperation::new,
      KettleToSparkRowFunction::new, KettleToFormatRowFunction::new );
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
    metricsAccumulator = subscriber.getMetricsAccumulator();
    operationLogger = Util.getOperationLogger( subscriber );

    LOG.logRowlevel( BaseMessages.getString( PKG, EXPECTED_OUTPUTS_COUNT, expectedOutputs.size() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, METRICS_ACCUMULATOR_CONFIGURED ) );

    Dataset<Row> dataset = subscriber.getDatasetInput().orElseGet( this::emptyDataset );
    LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_DATASET_OBTAINED ) );

    // Forward output only if expected, to avoid extra work counting rows
    expectedOutputs.forEach( output -> {
      subscriber.addDatasetOutput( output, dataset );
      LOG.logRowlevel( BaseMessages.getString( PKG, DATASET_OUTPUT_FORWARDED, output.getId() ) );
    });

    subscriber.registerDriverAction( () -> saveDefaultAction( dataset ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, APPLY_COMPLETED, getId() ) );
  }


  /**
   * The default action converts Rows to Strings using kettle content logic,
   * then uses Spark's .saveAsTextFile().
   */
  @VisibleForTesting
  protected void saveDefaultAction( Dataset<Row> dataset ) {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_SAVE_OPERATION, getId() ) );
    long startTime = System.currentTimeMillis();

    try {
      LOG.logRowlevel( BaseMessages.getString( PKG, CONVERTING_DATASET ) );
      Dataset<Row> rowDataset = convert( dataset );
      LOG.logRowlevel( BaseMessages.getString( PKG, DATASET_CONVERSION_COMPLETED ) );

      DataFrameWriter<org.apache.spark.sql.Row> writer = rowDataset.write().format( ORC_FORMAT );
      LOG.logRowlevel( BaseMessages.getString( PKG, DATAFRAME_WRITER_CREATED ) );

      // Configure save mode
      if ( orcOutputMetaBase.isOverrideOutput() ) {
        writer.mode( SaveMode.Overwrite );
        LOG.logRowlevel( BaseMessages.getString( PKG, SAVE_MODE_OVERWRITE ) );
      } else {
        writer.mode( SaveMode.ErrorIfExists );
        LOG.logRowlevel( BaseMessages.getString( PKG, SAVE_MODE_ERROR_IF_EXISTS ) );
      }

      // Configure compression
      String compressionType = orcOutputMetaBase.getCompressionType();
      if ( compressionType != null ) {
        writer.option( ORC_COMPRESS, compressionType );
        LOG.logRowlevel( BaseMessages.getString( PKG, COMPRESSION_SET, compressionType ) );
      }

      // Configure ORC options
      int compressSize = orcOutputMetaBase.getCompressSize();
      int stripeSize = orcOutputMetaBase.getStripeSize();
      int rowIndexStride = orcOutputMetaBase.getRowsBetweenEntries();

      writer.option( ORC_COMPRESS_SIZE, compressSize );
      writer.option( ORC_STRIPE_SIZE, stripeSize );
      writer.option( ORC_ROW_INDEX_STRIDE, rowIndexStride );

      LOG.logRowlevel( BaseMessages.getString( PKG, ORC_OPTIONS_CONFIGURED, compressSize, stripeSize, rowIndexStride ) );

      applyWriterTuning( writer );
      LOG.logRowlevel( BaseMessages.getString( PKG, WRITER_TUNING_APPLIED ) );

      String filename = orcOutputMetaBase.getFilename();
      orcOutputMetaBase.setFilename( filename );
      String translatedUri = FileUtil.translateUri( orcOutputMetaBase.constructOutputFilename(), transMeta );

      LOG.logDebug( BaseMessages.getString( PKG, WRITING_OUTPUT, translatedUri ) );
      writer.save( translatedUri );

      long elapsedTime = System.currentTimeMillis() - startTime;
      LOG.logDebug( BaseMessages.getString( PKG, SAVE_COMPLETED_SUCCESSFULLY, elapsedTime ) );
      LOG.logDebug( BaseMessages.getString( PKG, OUTPUT_LOCATION, translatedUri ) );

      if ( isFinalOperation ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, SENDING_FINAL_EVENT ) );
        FinalOperationEvent.sendEvent( sparkContext, getUUID() );
      }

    } catch ( Exception e ) {
      LOG.logError( BaseMessages.getString( PKG, ERROR_SAVING_OUTPUT, getId(), e.getMessage() ), e );
      LOG.logError( BaseMessages.getString( PKG, EXCEPTION_TYPE, e.getClass().getName() ) );
      if ( e.getCause() != null ) {
        LOG.logError( BaseMessages.getString( PKG, CAUSED_BY, e.getCause().getMessage() ) );
      }
      LOG.logError( BaseMessages.getString( PKG, OUTPUT_FILENAME_WAS, orcOutputMetaBase.getFilename() ) );
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
    }
  }


  private Dataset<Row> convert( Dataset<Row> input ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_TYPE_MAPPER ) );

    final OrcTypeMapper typeMapper =
      new OrcTypeMapper( MetaHelper.getRowMeta( orcOutputMetaBase.getParentStepMeta() ),
        orcOutputMetaBase.getOutputFields(), true, OrcSpec.DataType.class );

    LOG.logRowlevel( BaseMessages.getString( PKG, TYPE_MAPPER_CREATED, typeMapper.schema().fields().length ) );

    for ( int i = 0; i < typeMapper.schema().fields().length; i++ ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, OUTPUT_FIELD, ( i + 1 ), typeMapper.schema().fields()[i].name(),
        typeMapper.schema().fields()[i].dataType().simpleString() ) );
    }

    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_ROW_FUNCTION ) );
    RegisteredMapPartitionsFunction<Row, Row> function =
      new KettleToFormatRowFunction( operationUUID, metricsAccumulator, typeMapper )
        .asMapPartitionsFunction( orcOutputMetaBase.getParentStepMeta().getStepID() );

    LOG.logRowlevel( BaseMessages.getString( PKG, APPLYING_ROW_FUNCTION ) );
    Dataset<Row> result = input.mapPartitions( function, Encoders.row( typeMapper.schema() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, CONVERSION_TO_ORC_COMPLETED ) );

    return result;
  }
}
