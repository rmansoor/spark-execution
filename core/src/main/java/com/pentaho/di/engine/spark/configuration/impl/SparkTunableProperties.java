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

package com.pentaho.di.engine.spark.configuration.impl;

import com.google.common.collect.ImmutableMap;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Currently hard coded because we cannot simply include the bundles as they are designed today.  They have a dependency
 * on Spark which we do not want to introduce into Kettle.  In order to reflect on the tunable operations and determine
 * where which classes are annotated we would need to load the bundle without instantiating the plugins.  This has more
 * challenges than anticipated and we will not tackle them at this time.
 */
public class SparkTunableProperties {
  private static final Map<String, List<String>> stepMap = ImmutableMap.<String, List<String>>builder()
    .put( "ParquetInput", nonTunable() )
    .put( "ParquetOutput", multiTunable( dataFrameWriterTunable(), datasetTunable() ) )
    .put( "AvroOutput", multiTunable( dataFrameWriterTunable(), datasetTunable() ) )
    .put( "AvroInputNew", nonTunable() )
    .put( "OrcOutput", multiTunable( dataFrameWriterTunable(), datasetTunable() ) )
    .put( "OrcInput", nonTunable() )

    .put( "Dummy", datasetTunable() )

    .put( "TableInput", jdbcTunable() )
    // Reminder to add the other steps tunable options
    .put( "TextFileInput", nonTunable() )
    .put( "HadoopFileInputPlugin", nonTunable() )
    .put( "TextFileOutput", datasetTunable() )
    .put( "HadoopFileOutputPlugin", datasetTunable() )
    .put( "FilterRows", datasetTunable() )
    .put( "StreamLookup", datasetTunable() )
    .put( "SortRows", datasetTunable() )
    .put( "GroupBy", datasetTunable() )
    .put( "MemoryGroupBy", datasetTunable() )
    //    .put( "Unique", datasetTunable()
    //    .put( "UniqueRowsByHashSet", datasetTunable()
    .put( "MergeJoin", multiTunable( datasetTunable(), joinTunable() ) )
    .put( "RecordsFromStream", datasetTunable() )
    .put( "Abort", datasetTunable() )
    .put( "TransExecutor", datasetTunable() )
    .put( "RowsFromResult", datasetTunable() )
    .put( "RowsToResult", datasetTunable() )
    .put( "WriteToLog", datasetTunable() )
    .put( "MetaInject", datasetTunable() )
    .put( "SimpleMapping", datasetTunable() )
    .put( "MappingInput", datasetTunable() )
    .put( "MappingOutput", datasetTunable() )
    .put( "Mapping", datasetTunable() )
    .put( "TableOutput", datasetTunable() )
    .put( "SwitchCase", datasetTunable() )
    .put( "MergeRows", multiTunable( datasetTunable(), joinTunable() ) )
    .put( "JoinRows", multiTunable( datasetTunable(), joinTunable() ) )
    .put( "JavaFilter", datasetTunable() )

    // Step List Pulled from pdi-spark-hbase-ee beans.xml
    .put( "HBaseInput", nonTunable() )
    .put( "HBaseOutput", datasetTunable() )
    //    .put( "RecordsFromStream", datasetTunable()
    .put( "KafkaConsumerInput", nonTunable() )
    .put( "KinesisConsumer", nonTunable() )
    .put( "MQTTConsumer", nonTunable() )

    // Step List Pulled from pdi-spark-engine-operations-ee beans.xml
    .put( "AmqpConsumer", nonTunable() )

    // Steps that are not supported with Spark
    .put( "JobExecutor", nonTunable() )
    .put( "SingleThreader", nonTunable() )
    .put( "PrioritizeStreams", nonTunable() )
    .put( "Append", nonTunable() )
    .put( "BlockUntilStepsFinish", nonTunable() )
    .put( "S3CSVINPUT", nonTunable() )
    .put( "S3FileOutputPlugin", nonTunable() )
    .build();

  private SparkTunableProperties() {
  }

  /**
   * Retrieve properties for a step
   *
   * @param stepId Step ID to look up
   * @return step properties if found otherwise generic properties
   */
  public static List<String> getProperties( String stepId ) {
    return stepMap.containsKey( stepId ) ? stepMap.get( stepId ) : datasetTunable();
  }

  protected static List<String> dataFrameWriterTunable() {
    return Arrays.asList(
      "write.partitionBy.columns",
      "write.bucketBy.columns",
      "write.bucketBy.numBuckets",
      "write.sortBy.columns"
    );
  }

  protected static List<String> datasetTunable() {
    return Arrays.asList(
      "cache",
      "coalesce",
      "repartition.numPartitions",
      "repartition.columns",
      "persist.storageLevel"
    );
  }

  protected static List<String> joinTunable() {
    return Arrays.asList(
      "join.broadcast.stepName"
    );
  }

  protected static List<String> jdbcTunable() {
    return Arrays.asList(
      "read.jdbc.columnName",
      "read.jdbc.lowerBound",
      "read.jdbc.upperBound",
      "read.jdbc.numPartitions"
    );
  }

  private static List<String> nonTunable() {
    return Arrays.asList();
  }

  private static List<String> multiTunable( List<String>... tunables ) {
    return Stream.of( tunables ).flatMap( List::stream ).collect( Collectors.toList() );
  }
}
