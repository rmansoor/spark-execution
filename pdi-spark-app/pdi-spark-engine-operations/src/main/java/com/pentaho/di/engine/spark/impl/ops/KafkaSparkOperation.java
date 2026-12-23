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

import com.pentaho.di.engine.spark.api.BaseSparkStreamingOperation;
import com.pentaho.di.engine.spark.impl.functions.KafkaToKettleRowFunction;
import com.pentaho.di.engine.spark.impl.functions.ops.functions.WaitForeverFunction;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.streaming.api.java.JavaInputDStream;
import org.apache.spark.streaming.kafka010.CanCommitOffsets;
import org.apache.spark.streaming.kafka010.ConsumerStrategies;
import org.apache.spark.streaming.kafka010.HasOffsetRanges;
import org.apache.spark.streaming.kafka010.KafkaUtils;
import org.apache.spark.streaming.kafka010.LocationStrategies;
import org.apache.spark.streaming.kafka010.OffsetRange;
import org.pentaho.big.data.kettle.plugins.kafka.KafkaConsumerInputMeta;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.osgi.api.NamedClusterOsgi;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.kafka.clients.consumer.ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_ID_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG;
import static org.pentaho.big.data.kettle.plugins.kafka.KafkaConsumerInputMeta.ConnectionType.CLUSTER;

import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;

/**
 * Created by bgroves on 7/13/17.
 */
@SparkOperationMapping( stepIds = { "KafkaConsumerInput" } )
public class KafkaSparkOperation extends BaseSparkStreamingOperation {
  private static final Class<?> PKG = KafkaSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( KafkaSparkOperation.class );
  private static final String SPARK_PROP_PREFIX = "spark.";

  // Message keys
  private static final String INITIALIZING_OPERATION = "KafkaSparkOperation.InitializingOperation";
  private static final String META_LOADED_SUCCESSFULLY = "KafkaSparkOperation.MetaLoadedSuccessfully";
  private static final String KAFKA_CONFIGURATION = "KafkaSparkOperation.KafkaConfiguration";
  private static final String CONNECTION_TYPE = "KafkaSparkOperation.ConnectionType";
  private static final String CONSUMER_GROUP = "KafkaSparkOperation.ConsumerGroup";
  private static final String AUTO_COMMIT = "KafkaSparkOperation.AutoCommit";
  private static final String TOPICS_COUNT = "KafkaSparkOperation.TopicsCount";
  private static final String INITIALIZATION_COMPLETED = "KafkaSparkOperation.InitializationCompleted";
  private static final String BUILDING_STREAM = "KafkaSparkOperation.BuildingStream";
  private static final String CREATED_KAFKA_PARAMS_MAP = "KafkaSparkOperation.CreatedKafkaParamsMap";
  private static final String PROCESSING_CONFIG_ENTRIES = "KafkaSparkOperation.ProcessingConfigEntries";
  private static final String SET_SPARK_PROPERTY = "KafkaSparkOperation.SetSparkProperty";
  private static final String SET_KAFKA_PARAMETER = "KafkaSparkOperation.SetKafkaParameter";
  private static final String PROCESSED_CONFIGURATION = "KafkaSparkOperation.ProcessedConfiguration";
  private static final String USING_CLUSTER_CONNECTION = "KafkaSparkOperation.UsingClusterConnection";
  private static final String NAMED_CLUSTER = "KafkaSparkOperation.NamedCluster";
  private static final String BOOTSTRAP_SERVERS_CLUSTER = "KafkaSparkOperation.BootstrapServersCluster";
  private static final String USING_DIRECT_CONNECTION = "KafkaSparkOperation.UsingDirectConnection";
  private static final String BOOTSTRAP_SERVERS_DIRECT = "KafkaSparkOperation.BootstrapServersDirect";
  private static final String KEY_DESERIALIZER = "KafkaSparkOperation.KeyDeserializer";
  private static final String VALUE_DESERIALIZER = "KafkaSparkOperation.ValueDeserializer";
  private static final String CONSUMER_GROUP_SET = "KafkaSparkOperation.ConsumerGroupSet";
  private static final String AUTO_COMMIT_ENABLED = "KafkaSparkOperation.AutoCommitEnabled";
  private static final String SUBSCRIBING_TO_TOPICS = "KafkaSparkOperation.SubscribingToTopics";
  private static final String CREATING_DIRECT_STREAM = "KafkaSparkOperation.CreatingDirectStream";
  private static final String STREAM_CREATED_SUCCESSFULLY = "KafkaSparkOperation.StreamCreatedSuccessfully";
  private static final String MANUALLY_COMMITTING_OFFSETS = "KafkaSparkOperation.ManuallyCommittingOffsets";
  private static final String RETRIEVED_OFFSET_RANGES = "KafkaSparkOperation.RetrievedOffsetRanges";
  private static final String OFFSET_RANGE_DETAILS = "KafkaSparkOperation.OffsetRangeDetails";
  private static final String ASYNC_COMMIT_INITIATED = "KafkaSparkOperation.AsyncCommitInitiated";
  private static final String AUTO_COMMIT_ENABLED_SKIPPING = "KafkaSparkOperation.AutoCommitEnabledSkipping";
  private static final String MAPPING_PARTITIONS = "KafkaSparkOperation.MappingPartitions";
  private static final String CREATING_SPARK_SESSION = "KafkaSparkOperation.CreatingSparkSession";
  private static final String SPARK_SESSION_OBTAINED = "KafkaSparkOperation.SparkSessionObtained";
  private static final String CREATING_DATASET_FROM_RDD = "KafkaSparkOperation.CreatingDatasetFromRDD";
  private static final String DATASET_CREATED_PARTITIONS = "KafkaSparkOperation.DatasetCreatedPartitions";
  private static final String CREATING_KAFKA_FUNCTION = "KafkaSparkOperation.CreatingKafkaFunction";
  private static final String REGISTERING_FUNCTION = "KafkaSparkOperation.RegisteringFunction";
  private static final String APPLYING_MAP_PARTITIONS = "KafkaSparkOperation.ApplyingMapPartitions";
  private static final String MAP_PARTITIONS_COMPLETED = "KafkaSparkOperation.MapPartitionsCompleted";
  private static final String RESULT_DATASET_PARTITIONS = "KafkaSparkOperation.ResultDatasetPartitions";

  protected final transient KafkaConsumerInputMeta kafkaConsumerMeta;

  /**
   * Default Constructor
   * <p>
   * Called by reflection in {@link SparkOperationFactory}
   */
  @SuppressWarnings( "unused" )
  public KafkaSparkOperation( Operation operation, Transformation transformation,
                              StepMeta stepMeta, JavaSparkContext sparkContext,
                              ExecutionContext executionContext ) {
    super( operation, transformation, stepMeta, sparkContext, executionContext );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    kafkaConsumerMeta = MetaHelper.getTypedStepMeta( stepMeta, KafkaConsumerInputMeta.class );
    LOG.logRowlevel( BaseMessages.getString( PKG, META_LOADED_SUCCESSFULLY ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, KAFKA_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, CONNECTION_TYPE, kafkaConsumerMeta.getConnectionType() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, CONSUMER_GROUP, kafkaConsumerMeta.getConsumerGroup() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, AUTO_COMMIT, kafkaConsumerMeta.isAutoCommit() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, TOPICS_COUNT, kafkaConsumerMeta.getTopics() != null ? kafkaConsumerMeta.getTopics().size() : 0 ) );

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  @SuppressWarnings( "unused" ) public static SparkOperationFactory factory() {
    return new SparkOperationFactory( KafkaSparkOperation::new, KafkaToKettleRowFunction::new,
      WaitForeverFunction::new );
  }

  @Override
  protected JavaInputDStream buildStream() {
    LOG.logDebug( BaseMessages.getString( PKG, BUILDING_STREAM, getUUID() ) );

    Map<String, Object> kafkaParams = new HashMap<>();
    LOG.logRowlevel( BaseMessages.getString( PKG, CREATED_KAFKA_PARAMS_MAP ) );

    // Set any spark related properties on the spark context otherwise set it on the consumer
    SparkConf sparkConf = sparkContext.sc().conf();
    LOG.logRowlevel( BaseMessages.getString( PKG, PROCESSING_CONFIG_ENTRIES ) );

    kafkaConsumerMeta.getConfig().forEach( ( key, value ) -> {
      String propertyValue = transMeta.environmentSubstitute( value );
      if ( key.startsWith( SPARK_PROP_PREFIX ) ) {
        sparkConf.set( key, propertyValue );
        LOG.logRowlevel( BaseMessages.getString( PKG, SET_SPARK_PROPERTY, key, propertyValue ) );
      } else {
        kafkaParams.put( key, propertyValue );
        LOG.logRowlevel( BaseMessages.getString( PKG, SET_KAFKA_PARAMETER, key, propertyValue ) );
      }
    } );

    LOG.logDebug( BaseMessages.getString( PKG, PROCESSED_CONFIGURATION,
      kafkaConsumerMeta.getConfig().entrySet().stream()
        .filter( e -> e.getKey().startsWith( SPARK_PROP_PREFIX ) ).count(),
      kafkaConsumerMeta.getConfig().entrySet().stream()
        .filter( e -> !e.getKey().startsWith( SPARK_PROP_PREFIX ) ).count() ) );

    String bootstrapServers;
    if ( CLUSTER.equals( kafkaConsumerMeta.getConnectionType() ) ) {
      LOG.logDebug( BaseMessages.getString( PKG, USING_CLUSTER_CONNECTION ) );
      String clusterName = transMeta.environmentSubstitute( kafkaConsumerMeta.getClusterName() );
      LOG.logRowlevel( BaseMessages.getString( PKG, NAMED_CLUSTER, clusterName ) );

      NamedClusterOsgi namedCluster = transMeta.getNamedClusterServiceOsgi()
        .getNamedClusterByName( clusterName, transMeta.getEmbeddedMetaStore() );

      bootstrapServers = transMeta.environmentSubstitute( namedCluster.getKafkaBootstrapServers() );
      LOG.logDebug( BaseMessages.getString( PKG, BOOTSTRAP_SERVERS_CLUSTER, bootstrapServers ) );
      kafkaParams.put( BOOTSTRAP_SERVERS_CONFIG, bootstrapServers );
    } else {
      LOG.logDebug( BaseMessages.getString( PKG, USING_DIRECT_CONNECTION ) );
      bootstrapServers = transMeta.environmentSubstitute( kafkaConsumerMeta.getDirectBootstrapServers() );
      LOG.logDebug( BaseMessages.getString( PKG, BOOTSTRAP_SERVERS_DIRECT, bootstrapServers ) );
      kafkaParams.put( BOOTSTRAP_SERVERS_CONFIG, bootstrapServers );
    }

    String keyDeserializer = kafkaConsumerMeta.getKeyField().getOutputType().getKafkaDeserializerClass().getName();
    String valueDeserializer = kafkaConsumerMeta.getMessageField().getOutputType().getKafkaDeserializerClass().getName();
    LOG.logRowlevel( BaseMessages.getString( PKG, KEY_DESERIALIZER, keyDeserializer ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, VALUE_DESERIALIZER, valueDeserializer ) );

    kafkaParams.put( KEY_DESERIALIZER_CLASS_CONFIG, keyDeserializer );
    kafkaParams.put( VALUE_DESERIALIZER_CLASS_CONFIG, valueDeserializer );

    String consumerGroup = transMeta.environmentSubstitute( kafkaConsumerMeta.getConsumerGroup() );
    LOG.logDebug( BaseMessages.getString( PKG, CONSUMER_GROUP_SET, consumerGroup ) );
    kafkaParams.put( GROUP_ID_CONFIG, consumerGroup );

    boolean autoCommit = kafkaConsumerMeta.isAutoCommit();
    LOG.logDebug( BaseMessages.getString( PKG, AUTO_COMMIT_ENABLED, autoCommit ) );
    kafkaParams.put( ENABLE_AUTO_COMMIT_CONFIG, autoCommit );

    List<String> topics = kafkaConsumerMeta.getTopics();
    topics = topics.stream()
      .map( transMeta::environmentSubstitute )
      .collect( Collectors.toList() );

    LOG.logDebug( BaseMessages.getString( PKG, SUBSCRIBING_TO_TOPICS, topics.size(), String.join( ", ", topics ) ) );

    LOG.logDebug( BaseMessages.getString( PKG, CREATING_DIRECT_STREAM ) );
    JavaInputDStream<ConsumerRecord<Object, Object>> stream = KafkaUtils.createDirectStream(
        javaStreamingContext,
        LocationStrategies.PreferConsistent(),
        ConsumerStrategies.Subscribe( topics, kafkaParams )
      );

    LOG.logDebug( BaseMessages.getString( PKG, STREAM_CREATED_SUCCESSFULLY ) );
    return stream;
  }

  @Override protected void postExecution( JavaRDD javaRDD, JavaInputDStream<?> stream ) {
    if ( !kafkaConsumerMeta.isAutoCommit() ) {
      LOG.logDebug( BaseMessages.getString( PKG, MANUALLY_COMMITTING_OFFSETS, getUUID() ) );

      OffsetRange[] offsetRanges = ( (HasOffsetRanges) javaRDD.rdd() ).offsetRanges();
      LOG.logRowlevel( BaseMessages.getString( PKG, RETRIEVED_OFFSET_RANGES, offsetRanges.length ) );

      for ( int i = 0; i < offsetRanges.length; i++ ) {
        OffsetRange range = offsetRanges[i];
        LOG.logRowlevel( BaseMessages.getString( PKG, OFFSET_RANGE_DETAILS,
          i + 1, range.topic(), range.partition(), range.fromOffset(), range.untilOffset() ) );
      }

      ( (CanCommitOffsets) stream.inputDStream() ).commitAsync( offsetRanges );
      LOG.logDebug( BaseMessages.getString( PKG, ASYNC_COMMIT_INITIATED, offsetRanges.length ) );
    } else {
      LOG.logRowlevel( BaseMessages.getString( PKG, AUTO_COMMIT_ENABLED_SKIPPING ) );
    }
  }

  @Override
  protected Dataset<Row> mapPartitions( JavaRDD javaRDD ) {
    LOG.logDebug( BaseMessages.getString( PKG, MAPPING_PARTITIONS, getUUID() ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_SPARK_SESSION ) );
    SparkSession sparkSession = SparkSession.builder().getOrCreate();
    LOG.logRowlevel( BaseMessages.getString( PKG, SPARK_SESSION_OBTAINED ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_DATASET_FROM_RDD ) );
    Dataset dataset = sparkSession.createDataset( javaRDD.rdd(), Encoders.javaSerialization( ConsumerRecord.class ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, DATASET_CREATED_PARTITIONS, dataset.rdd().getNumPartitions() ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_KAFKA_FUNCTION ) );
    KafkaToKettleRowFunction rowFunction = new KafkaToKettleRowFunction(
      operationUUID,
      consumerMeta.getParentStepMeta(),
      subscriber.getMetricsAccumulator() );
    LOG.logRowlevel( BaseMessages.getString( PKG, REGISTERING_FUNCTION, consumerMeta.getParentStepMeta().getStepID() ) );

    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_MAP_PARTITIONS ) );
    Dataset<Row> result = dataset.mapPartitions(
      rowFunction.asRegisteredFunction( consumerMeta.getParentStepMeta().getStepID() )
        .toMapPartitionsFunction(),
      Encoders.javaSerialization( Row.class )
    );

    LOG.logDebug( BaseMessages.getString( PKG, MAP_PARTITIONS_COMPLETED ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, RESULT_DATASET_PARTITIONS, result.rdd().getNumPartitions() ) );

    return result;
  }
}
