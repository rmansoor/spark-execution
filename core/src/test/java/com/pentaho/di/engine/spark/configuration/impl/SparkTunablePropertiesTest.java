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

import org.junit.Test;

import java.util.Arrays;
import java.util.List;

import static org.pentaho.di.core.util.Assert.assertFalse;
import static org.pentaho.di.core.util.Assert.assertTrue;

public class SparkTunablePropertiesTest {

  @Test
  public void testGenericDatasetTunable() {
    assertTrue( SparkTunableProperties.getProperties( "badID" ).contains( "cache" ) );
    assertFalse( SparkTunableProperties.getProperties( "badID" ).contains( "read.jdbc.columnName" ) );

  }

  @Test
  public void testJoinTunable() {
    assertTrue( SparkTunableProperties.getProperties( "MergeJoin" ).contains( "join.broadcast.stepName" ) );
    assertTrue( SparkTunableProperties.getProperties( "JoinRows" ).contains( "join.broadcast.stepName" ) );
    assertTrue( SparkTunableProperties.getProperties( "MergeRows" ).contains( "join.broadcast.stepName" ) );
    assertFalse( SparkTunableProperties.getProperties( "badID" ).contains( "join.broadcast.stepName" ) );

  }

  @Test
  public void testJdbcTunable() {
    List<String> properties = SparkTunableProperties.getProperties( "TableInput" );
    assertTrue( properties.contains( "read.jdbc.columnName" ) );
    assertFalse( properties.contains( "cache" ) );
  }

  @Test
  public void testNonTunable() {
    Arrays.stream( new String[] { "AvroInputNew", "JobExecutor", "SingleThreader",
      "PrioritizeStreams", "BlockUntilStepsFinish", "Append", "S3CSVINPUT", "S3FileOutputPlugin" } ).forEach(
      str -> {
        List<String> properties = SparkTunableProperties.getProperties( str );
        assertTrue( properties.isEmpty() );
      }
    );
  }

  @Test
  // This is requried because if spark is sent a tunning property it does not recognize it
  // ignores it and does inform the user it is being ignored.
  public void guardAgainstBreakingSparkInterface() {
    // dataframe Tunable check
    assertTrue( 4 == SparkTunableProperties.dataFrameWriterTunable().size() );
    assertTrue( "write.partitionBy.columns".equals( SparkTunableProperties.dataFrameWriterTunable().get( 0 ) ) );
    assertTrue( "write.bucketBy.columns".equals( SparkTunableProperties.dataFrameWriterTunable().get( 1 ) ) );
    assertTrue( "write.bucketBy.numBuckets".equals( SparkTunableProperties.dataFrameWriterTunable().get( 2 ) ) );
    assertTrue( "write.sortBy.columns".equals( SparkTunableProperties.dataFrameWriterTunable().get( 3 ) ) );

    // dataset Tunable check
    assertTrue( 5 == SparkTunableProperties.datasetTunable().size() );
    assertTrue( "cache".equals( SparkTunableProperties.datasetTunable().get( 0 ) ) );
    assertTrue( "coalesce".equals( SparkTunableProperties.datasetTunable().get( 1 ) ) );
    assertTrue( "repartition.numPartitions".equals( SparkTunableProperties.datasetTunable().get( 2 ) ) );
    assertTrue( "repartition.columns".equals( SparkTunableProperties.datasetTunable().get( 3 ) ) );
    assertTrue( "persist.storageLevel".equals( SparkTunableProperties.datasetTunable().get( 4 ) ) );

    // broadcast Tunable check
    assertTrue( 1 == SparkTunableProperties.joinTunable().size() );
    assertTrue( "join.broadcast.stepName".equals( SparkTunableProperties.joinTunable().get( 0 ) ) );

    // jdbc Tunable check
    assertTrue( 4 == SparkTunableProperties.jdbcTunable().size() );
    assertTrue( "read.jdbc.columnName".equals( SparkTunableProperties.jdbcTunable().get( 0 ) ) );
    assertTrue( "read.jdbc.lowerBound".equals( SparkTunableProperties.jdbcTunable().get( 1 ) ) );
    assertTrue( "read.jdbc.upperBound".equals( SparkTunableProperties.jdbcTunable().get( 2 ) ) );
    assertTrue( "read.jdbc.numPartitions".equals( SparkTunableProperties.jdbcTunable().get( 3 ) ) );

  }

}
