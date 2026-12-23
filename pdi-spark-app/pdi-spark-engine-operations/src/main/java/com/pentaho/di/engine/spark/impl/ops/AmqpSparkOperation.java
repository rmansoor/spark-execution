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

import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.api.BaseSparkStreamingOperation;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.functions.ops.functions.Tuple4ToKettleRowFunction;
import com.pentaho.di.engine.spark.impl.functions.ops.functions.WaitForeverFunction;
import com.pentaho.di.engine.spark.impl.receivers.AmqpSparkReceiver;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.trans.steps.amqp.AmqpConsumerMeta;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.streaming.api.java.JavaInputDStream;
import org.pentaho.di.core.exception.KettleStepException;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.util.serialization.BaseSerializingMeta;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.streaming.common.BaseStreamStepMeta;
import scala.Tuple4;

import java.util.Map;

@SparkOperationMapping( stepIds = { "AmqpConsumer" } )
public class AmqpSparkOperation extends BaseSparkStreamingOperation {

  private static final Class<?> PKG = AmqpSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( AmqpSparkOperation.class );

  // Message keys
  private static final String INITIALIZING_OPERATION = "AmqpSparkOperation.InitializingOperation";
  private static final String INITIALIZATION_COMPLETED = "AmqpSparkOperation.InitializationCompleted";
  private static final String BUILDING_INPUT_STREAM = "AmqpSparkOperation.BuildingInputStream";
  private static final String CONNECTION_PARAMETERS = "AmqpSparkOperation.ConnectionParameters";
  private static final String PARAMETER_KEY_VALUE = "AmqpSparkOperation.ParameterKeyValue";
  private static final String INPUT_STREAM_CREATED = "AmqpSparkOperation.InputStreamCreated";
  private static final String ERROR_BUILDING_STREAM = "AmqpSparkOperation.ErrorBuildingStream";
  private static final String CREATING_RECEIVER = "AmqpSparkOperation.CreatingReceiver";
  private static final String MESSAGE_DATA_TYPE = "AmqpSparkOperation.MessageDataType";
  private static final String HEADER_MATCHING_MODE = "AmqpSparkOperation.HeaderMatchingMode";
  private static final String RECEIVER_CREATED = "AmqpSparkOperation.ReceiverCreated";
  private static final String MAPPING_PARTITIONS = "AmqpSparkOperation.MappingPartitions";
  private static final String PROCESSING_MESSAGES = "AmqpSparkOperation.ProcessingMessages";
  private static final String ROW_METADATA_RETRIEVED = "AmqpSparkOperation.RowMetadataRetrieved";
  private static final String FIELD_INFO = "AmqpSparkOperation.FieldInfo";
  private static final String ERROR_RETRIEVING_METADATA = "AmqpSparkOperation.ErrorRetrievingMetadata";
  private static final String MAPPING_COMPLETED = "AmqpSparkOperation.MappingCompleted";

  protected final transient AmqpConsumerMeta amqpConsumerMeta;

  /**
   * Default Constructor
   * <p>
   * Called by reflection in {@link SparkOperationFactory}
   */
  @SuppressWarnings( "unused" )
  public AmqpSparkOperation( Operation operation, Transformation transformation,
                             StepMeta stepMeta, JavaSparkContext sparkContext,
                             ExecutionContext executionContext ) {
    super( operation, transformation, stepMeta, sparkContext, executionContext );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    BaseSerializingMeta serializingMeta = MetaHelper.getTypedStepMeta( stepMeta, AmqpConsumerMeta.class );
    this.amqpConsumerMeta = (AmqpConsumerMeta) serializingMeta.withVariables( transMeta );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( AmqpSparkOperation::new, WaitForeverFunction::new );
  }

  @Override
  protected JavaInputDStream buildStream() {
    LOG.logDebug( BaseMessages.getString( PKG, BUILDING_INPUT_STREAM, getId() ) );
    try {
      Map<String, String> params = amqpConsumerMeta.toParamMap();
      Map<String, String> headers = amqpConsumerMeta.getHeaders();

      LOG.logRowlevel( BaseMessages.getString( PKG, CONNECTION_PARAMETERS ) );
      if ( params != null ) {
        for ( Map.Entry<String, String> entry : params.entrySet() ) {
          String value = entry.getKey().toLowerCase().contains( "password" ) ? "******" : entry.getValue();
          LOG.logRowlevel( BaseMessages.getString( PKG, PARAMETER_KEY_VALUE, entry.getKey(), value ) );
        }
      }

      JavaInputDStream stream = javaStreamingContext.receiverStream(
        createReceiver( params, headers, amqpConsumerMeta.matchAnyHeader,
          this.getUUID(), amqpConsumerMeta.getMessageDataType() )
      );

      LOG.logDebug( BaseMessages.getString( PKG, INPUT_STREAM_CREATED ) );
      return stream;

    } catch ( Exception e ) {
      LOG.logError( BaseMessages.getString( PKG, ERROR_BUILDING_STREAM, e.getMessage() ), e );
      throw e;
    }
  }

  protected AmqpSparkReceiver createReceiver( Map<String, String> params, Map<String, String> headers,
                                              boolean matchAnyHeader, String operationId, int messageDataType ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_RECEIVER, operationId ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MESSAGE_DATA_TYPE, messageDataType ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, HEADER_MATCHING_MODE, matchAnyHeader ? "ANY" : "ALL" ) );

    AmqpSparkReceiver receiver = new AmqpSparkReceiver( params, headers, matchAnyHeader, operationId, messageDataType );
    LOG.logDebug( BaseMessages.getString( PKG, RECEIVER_CREATED ) );

    return receiver;
  }

  @Override
  @SuppressWarnings( "unchecked" )
  protected Dataset<Row> mapPartitions( JavaRDD javaRDD ) {
    LOG.logDebug( BaseMessages.getString( PKG, MAPPING_PARTITIONS ) );
    SparkSession sparkSession = SparkSession.builder().getOrCreate();
    Dataset dataset = sparkSession.createDataset( javaRDD.rdd(), Encoders.javaSerialization( Tuple4.class ) );

    long messageCount = dataset.count();
    LOG.logDebug( BaseMessages.getString( PKG, PROCESSING_MESSAGES, messageCount ) );

    RowMeta rowMeta = null;
    try {
      rowMeta = ( (BaseStreamStepMeta) consumerMeta.getParentStepMeta().getStepMetaInterface() )
        .getRowMeta( consumerMeta.getName(), consumerMeta.getParentStepMeta().getParentTransMeta() );

      LOG.logRowlevel( BaseMessages.getString( PKG, ROW_METADATA_RETRIEVED, rowMeta.size() ) );
      for ( int i = 0; i < rowMeta.size(); i++ ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, FIELD_INFO, (i+1), rowMeta.getValueMeta(i).getName(),
          rowMeta.getValueMeta(i).getTypeDesc() ) );
      }

    } catch ( KettleStepException e ) {
      LOG.logError( BaseMessages.getString( PKG, ERROR_RETRIEVING_METADATA, e.getMessage() ), e );
      OperationErrorEvent.sendEvent( sparkContext, this.getUUID(), e );
    }

    Dataset<Row> result = dataset.mapPartitions(
      getMapFunction( rowMeta, subscriber.getMetricsAccumulator() ),
      Encoders.javaSerialization( Row.class ) );

    LOG.logDebug( BaseMessages.getString( PKG, MAPPING_COMPLETED ) );
    return result;
  }

  protected Tuple4ToKettleRowFunction getMapFunction( RowMeta rowMeta, MetricsAccumulator metricsAccumulator ) {
    return new Tuple4ToKettleRowFunction( rowMeta, metricsAccumulator );
  }
}
