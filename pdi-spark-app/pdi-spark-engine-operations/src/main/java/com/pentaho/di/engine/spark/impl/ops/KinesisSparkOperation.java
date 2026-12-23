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

import com.amazonaws.services.kinesis.clientlibrary.lib.worker.InitialPositionInStream;
import com.pentaho.di.engine.spark.api.BaseSparkStreamingOperation;
import com.pentaho.di.engine.spark.impl.functions.ObjectArrayToKettleRowFunction;
import com.pentaho.di.engine.spark.impl.functions.ops.functions.KinesisMessageHandler;
import com.pentaho.di.engine.spark.impl.functions.ops.functions.WaitForeverFunction;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.streaming.Duration;
import org.apache.spark.streaming.api.java.JavaInputDStream;
import org.apache.spark.streaming.kinesis.KinesisInitialPositions;
import org.apache.spark.streaming.kinesis.KinesisInputDStream;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.util.serialization.StepMetaProps;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.streaming.common.BaseStreamStepMeta;
import scala.reflect.ClassTag;
import scala.reflect.ClassTag$;

import static com.google.common.base.Preconditions.checkArgument;
import static org.pentaho.di.core.row.ValueMetaInterface.getTypeCode;
import static org.pentaho.di.core.util.StringUtil.isEmpty;
import static org.pentaho.di.i18n.BaseMessages.getString;

import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;

@SparkOperationMapping( stepIds = { "KinesisConsumer" } )
public class KinesisSparkOperation extends BaseSparkStreamingOperation {

  public static final Class<KinesisSparkOperation> PKG = KinesisSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( KinesisSparkOperation.class );

  // Message keys
  private static final String INITIALIZING_OPERATION = "KinesisSparkOperation.InitializingOperation";
  private static final String STEP_META_LOADED = "KinesisSparkOperation.StepMetaLoaded";
  private static final String MESSAGE_DATA_TYPE_KEY = "KinesisSparkOperation.MessageDataType";
  private static final String MESSAGE_HANDLER_INITIALIZED = "KinesisSparkOperation.MessageHandlerInitialized";
  private static final String INITIALIZATION_COMPLETED = "KinesisSparkOperation.InitializationCompleted";
  private static final String BUILDING_STREAM = "KinesisSparkOperation.BuildingStream";
  private static final String CREATED_CLASS_TAG = "KinesisSparkOperation.CreatedClassTag";
  private static final String STREAM_CONFIGURATION = "KinesisSparkOperation.StreamConfiguration";
  private static final String REGION_KEY = "KinesisSparkOperation.Region";
  private static final String APPLICATION_NAME_KEY = "KinesisSparkOperation.ApplicationName";
  private static final String STREAM_NAME_KEY = "KinesisSparkOperation.StreamName";
  private static final String CHECKPOINT_INTERVAL = "KinesisSparkOperation.CheckpointInterval";
  private static final String INITIAL_POSITION = "KinesisSparkOperation.InitialPosition";
  private static final String BUILDING_DSTREAM = "KinesisSparkOperation.BuildingDStream";
  private static final String DSTREAM_CREATED = "KinesisSparkOperation.DStreamCreated";
  private static final String JAVA_DSTREAM_CREATED = "KinesisSparkOperation.JavaDStreamCreated";
  private static final String RETRIEVING_PROPERTY = "KinesisSparkOperation.RetrievingProperty";
  private static final String PROPERTY_EMPTY = "KinesisSparkOperation.PropertyEmpty";
  private static final String PROPERTY_RETRIEVED = "KinesisSparkOperation.PropertyRetrieved";
  private static final String MAPPING_PARTITIONS = "KinesisSparkOperation.MappingPartitions";
  private static final String CREATING_SPARK_SESSION = "KinesisSparkOperation.CreatingSparkSession";
  private static final String SPARK_SESSION_OBTAINED = "KinesisSparkOperation.SparkSessionObtained";
  private static final String CREATING_DATASET = "KinesisSparkOperation.CreatingDataset";
  private static final String DATASET_CREATED_PARTITIONS = "KinesisSparkOperation.DatasetCreatedPartitions";
  private static final String CREATING_ROW_FUNCTION = "KinesisSparkOperation.CreatingRowFunction";
  private static final String REGISTERING_FUNCTION = "KinesisSparkOperation.RegisteringFunction";
  private static final String APPLYING_MAP_PARTITIONS = "KinesisSparkOperation.ApplyingMapPartitions";
  private static final String MAP_PARTITIONS_COMPLETED = "KinesisSparkOperation.MapPartitionsCompleted";
  private static final String RESULT_DATASET_PARTITIONS = "KinesisSparkOperation.ResultDatasetPartitions";

  // These properties should be the same as the ones defined in KinesisConsumerMeta & KinesisMeta; but due to class
  // loading issues we've redefined them here.
  private static final String MESSAGE_DATA_TYPE = "MESSAGE_DATA_TYPE";
  private static final String REGION = "REGION";
  private static final String APPLICATION_NAME = "APPLICATION_NAME";
  private static final String STREAM_NAME = "STREAM_NAME";
  protected final transient StepMetaProps kinesisMetaProps;
  KinesisMessageHandler messageHandler;

  /**
   * Default Constructor
   * <p>
   * Called by reflection in {@link SparkOperationFactory}
   */
  @SuppressWarnings( "unused" )
  public KinesisSparkOperation( Operation operation, Transformation transformation,
                                StepMeta stepMeta, JavaSparkContext sparkContext,
                                ExecutionContext executionContext ) {
    super( operation, transformation, stepMeta, sparkContext, executionContext );
    LOG.logDebug( getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    kinesisMetaProps = StepMetaProps.from( stepMeta.getStepMetaInterface() );
    LOG.logRowlevel( getString( PKG, STEP_META_LOADED ) );

    String messageDataType = (String) getMetaProperty( MESSAGE_DATA_TYPE );
    int typeCode = getTypeCode( messageDataType );
    LOG.logRowlevel( getString( PKG, MESSAGE_DATA_TYPE_KEY, messageDataType, typeCode ) );

    messageHandler = new KinesisMessageHandler( typeCode );
    LOG.logRowlevel( getString( PKG, MESSAGE_HANDLER_INITIALIZED ) );

    LOG.logDebug( getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  @SuppressWarnings( "unused" ) public static SparkOperationFactory factory() {
    return new SparkOperationFactory( KinesisSparkOperation::new, ObjectArrayToKettleRowFunction::new,
      WaitForeverFunction::new );
  }

  @Override protected JavaInputDStream buildStream() {
    LOG.logDebug( getString( PKG, BUILDING_STREAM, getUUID() ) );

    ClassTag<Object[]> classTag = ClassTag$.MODULE$.apply( Object[].class );
    LOG.logRowlevel( getString( PKG, CREATED_CLASS_TAG ) );

    String region = (String) getMetaProperty( REGION );
    String applicationName = (String) getMetaProperty( APPLICATION_NAME );
    String streamName = (String) getMetaProperty( STREAM_NAME );
    String duration = (String) getMetaProperty( BaseStreamStepMeta.DURATION );

    LOG.logDebug( getString( PKG, STREAM_CONFIGURATION ) );
    LOG.logDebug( getString( PKG, REGION_KEY, region ) );
    LOG.logDebug( getString( PKG, APPLICATION_NAME_KEY, applicationName ) );
    LOG.logDebug( getString( PKG, STREAM_NAME_KEY, streamName ) );
    LOG.logDebug( getString( PKG, CHECKPOINT_INTERVAL, duration ) );
    LOG.logDebug( getString( PKG, INITIAL_POSITION ) );

    LOG.logRowlevel( getString( PKG, BUILDING_DSTREAM ) );
    KinesisInputDStream<Object[]> dStream = KinesisInputDStream.builder()
      .regionName( region )
      .initialPosition( KinesisInitialPositions.fromKinesisInitialPosition( InitialPositionInStream.LATEST ) )
      .checkpointAppName( applicationName )
      .checkpointInterval( new Duration( Long.parseLong( duration ) ) )
      .streamName( streamName )
      .streamingContext( javaStreamingContext )
      .buildWithMessageHandler( messageHandler, classTag );

    LOG.logDebug( getString( PKG, DSTREAM_CREATED ) );

    JavaInputDStream<Object[]> javaDStream = JavaInputDStream.fromInputDStream( dStream, classTag );
    LOG.logDebug( getString( PKG, JAVA_DSTREAM_CREATED ) );

    return javaDStream;
  }

  private Object getMetaProperty( String property ) {
    LOG.logRowlevel( getString( PKG, RETRIEVING_PROPERTY, property ) );

    Object value = kinesisMetaProps.getPropertyValue( "", property ).get( 0 );
    checkArgument( !isEmpty( property ), getString( PKG, "KinesisSparkOperation.FieldCannotBeEmpty", property ) );

    if ( value == null || ( value instanceof String && isEmpty( (String) value ) ) ) {
      LOG.logError( getString( PKG, PROPERTY_EMPTY, property ) );
    } else {
      LOG.logRowlevel( getString( PKG, PROPERTY_RETRIEVED, property, value ) );
    }

    return value;
  }

  @SuppressWarnings( "unchecked" ) @Override protected Dataset<Row> mapPartitions( JavaRDD javaRDD ) {
    LOG.logDebug( getString( PKG, MAPPING_PARTITIONS, getUUID() ) );

    LOG.logRowlevel( getString( PKG, CREATING_SPARK_SESSION ) );
    SparkSession sparkSession = SparkSession.builder().getOrCreate();
    LOG.logRowlevel( getString( PKG, SPARK_SESSION_OBTAINED ) );

    LOG.logRowlevel( getString( PKG, CREATING_DATASET ) );
    Dataset dataset = sparkSession.createDataset( javaRDD.rdd(), Encoders.javaSerialization( Object[].class ) );
    LOG.logRowlevel( getString( PKG, DATASET_CREATED_PARTITIONS, dataset.rdd().getNumPartitions() ) );

    LOG.logRowlevel( getString( PKG, CREATING_ROW_FUNCTION ) );
    ObjectArrayToKettleRowFunction rowFunction = new ObjectArrayToKettleRowFunction(
      operationUUID,
      consumerMeta.getParentStepMeta(),
      subscriber.getMetricsAccumulator() );
    LOG.logRowlevel( getString( PKG, REGISTERING_FUNCTION, consumerMeta.getParentStepMeta().getStepID() ) );

    LOG.logDebug( getString( PKG, APPLYING_MAP_PARTITIONS ) );
    Dataset<Row> result = dataset.mapPartitions(
      rowFunction.asRegisteredFunction( consumerMeta.getParentStepMeta().getStepID() )
        .toMapPartitionsFunction(),
      Encoders.javaSerialization( Row.class )
    );

    LOG.logDebug( getString( PKG, MAP_PARTITIONS_COMPLETED ) );
    LOG.logRowlevel( getString( PKG, RESULT_DATASET_PARTITIONS, result.rdd().getNumPartitions() ) );

    return result;
  }
}
