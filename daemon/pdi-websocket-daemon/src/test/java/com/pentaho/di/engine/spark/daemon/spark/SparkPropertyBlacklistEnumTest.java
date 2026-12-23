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

package com.pentaho.di.engine.spark.daemon.spark;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Test Case for SparkPropertyBlacklistEnum class.
 * <p>
 * Created by Joe Rice 1/15/2017
 */
public class SparkPropertyBlacklistEnumTest {

  @Test
  public void testGetSparkPropBlacklistEnumPositive() {
    SparkPropertyBlacklistEnum blacklistEnum = SparkPropertyBlacklistEnum.getSparkPropBlacklistEnum( "spark.master" );

    assertEquals( SparkPropertyBlacklistEnum.SPARK_MASTER_PROP, blacklistEnum );
  }

  @Test
  public void testGetSparkPropBlacklistEnumForAllEnums() {
    // Test SPARK_MASTER_PROP
    SparkPropertyBlacklistEnum masterEnum = SparkPropertyBlacklistEnum.getSparkPropBlacklistEnum( "spark.master" );
    assertEquals( SparkPropertyBlacklistEnum.SPARK_MASTER_PROP, masterEnum );

    // Test SPARK_JARS_PROP
    SparkPropertyBlacklistEnum jarsEnum = SparkPropertyBlacklistEnum.getSparkPropBlacklistEnum( "spark.jars" );
    assertEquals( SparkPropertyBlacklistEnum.SPARK_JARS_PROP, jarsEnum );

    // Test SPARK_APP_NAME
    SparkPropertyBlacklistEnum appNameEnum = SparkPropertyBlacklistEnum.getSparkPropBlacklistEnum( "spark.app.name" );
    assertEquals( SparkPropertyBlacklistEnum.SPARK_APP_NAME, appNameEnum );

    // Test SPARK_KUBERNETES_DRIVER_LABEL_REQUEST_ID
    SparkPropertyBlacklistEnum kubeDriverEnum = SparkPropertyBlacklistEnum.getSparkPropBlacklistEnum( 
      "spark.kubernetes.driver.label.spark-execution-request-id" );
    assertEquals( SparkPropertyBlacklistEnum.SPARK_KUBERNETES_DRIVER_LABEL_REQUEST_ID, kubeDriverEnum );

    // Test SPARK_KUBERNETES_EXECUTOR_LABEL_REQUEST_ID
    SparkPropertyBlacklistEnum kubeExecutorEnum = SparkPropertyBlacklistEnum.getSparkPropBlacklistEnum( 
      "spark.kubernetes.executor.label.spark-execution-request-id" );
    assertEquals( SparkPropertyBlacklistEnum.SPARK_KUBERNETES_EXECUTOR_LABEL_REQUEST_ID, kubeExecutorEnum );
  }

  @Test
  public void testGetSparkPropBlacklistEnumNegativePropNotFound() {
    SparkPropertyBlacklistEnum blacklistEnum =
      SparkPropertyBlacklistEnum.getSparkPropBlacklistEnum( "prop.does.not.exist" );

    assertNull( blacklistEnum );
  }

  @Test
  public void testGetSparkPropBlacklistEnumNegativeNullProp() {
    SparkPropertyBlacklistEnum blacklistEnum = SparkPropertyBlacklistEnum.getSparkPropBlacklistEnum( null );

    assertNull( blacklistEnum );
  }

  @Test
  public void testGetSparkPropBlacklistEnumNegativeEmptyString() {
    SparkPropertyBlacklistEnum blacklistEnum = SparkPropertyBlacklistEnum.getSparkPropBlacklistEnum( " " );

    assertNull( blacklistEnum );
  }

  @Test
  public void testIsSparkPropertyBlacklistedPositive() {
    boolean isPropBlacklisted = SparkPropertyBlacklistEnum.isSparkPropertyBlacklisted( "spark.master" );

    assertTrue( isPropBlacklisted );
  }

  @Test
  public void testIsSparkPropertyBlacklistedForAllEnums() {
    // Test all blacklisted properties return true
    assertTrue( "spark.master should be blacklisted",
        SparkPropertyBlacklistEnum.isSparkPropertyBlacklisted( "spark.master" ) );

    assertTrue( "spark.jars should be blacklisted",
        SparkPropertyBlacklistEnum.isSparkPropertyBlacklisted( "spark.jars" ) );

    assertTrue( "spark.app.name should be blacklisted",
        SparkPropertyBlacklistEnum.isSparkPropertyBlacklisted( "spark.app.name" ) );

    assertTrue( "spark.kubernetes.driver.label.spark-execution-request-id should be blacklisted",
        SparkPropertyBlacklistEnum.isSparkPropertyBlacklisted( "spark.kubernetes.driver.label.spark-execution-request-id" ) );

    assertTrue( "spark.kubernetes.executor.label.spark-execution-request-id should be blacklisted",
        SparkPropertyBlacklistEnum.isSparkPropertyBlacklisted( "spark.kubernetes.executor.label.spark-execution-request-id" ) );
  }

  @Test
  public void testIsSparkPropertyBlacklistedNegativePropNotFound() {
    boolean isPropBlacklisted = SparkPropertyBlacklistEnum.isSparkPropertyBlacklisted( "prop.does.not.exist" );

    assertFalse( isPropBlacklisted );
  }

  @Test
  public void testIsSparkPropertyBlacklistedNegativeNullProp() {
    boolean isPropBlacklisted = SparkPropertyBlacklistEnum.isSparkPropertyBlacklisted( null );

    assertFalse( isPropBlacklisted );
  }

  @Test
  public void testIsSparkPropertyBlacklistedNegativeEmptyProp() {
    boolean isPropBlacklisted = SparkPropertyBlacklistEnum.isSparkPropertyBlacklisted( " " );

    assertFalse( isPropBlacklisted );
  }

  /**
   * Test to verify the total number of blacklisted properties.
   * This test MUST be updated whenever a new property is added or removed from the enum.
   * This ensures developers are aware when the blacklist is being modified.
   * Current count: 5 properties
   * - SPARK_MASTER_PROP
   * - SPARK_JARS_PROP
   * - SPARK_APP_NAME
   * - SPARK_KUBERNETES_DRIVER_LABEL_REQUEST_ID
   * - SPARK_KUBERNETES_EXECUTOR_LABEL_REQUEST_ID
   */
  @Test
  public void testSparkPropertyBlacklistEnumCount() {
    SparkPropertyBlacklistEnum[] allEnums = SparkPropertyBlacklistEnum.values();
    assertEquals( "Expected exactly 5 blacklisted Spark properties. "
        + "If this test fails, please update the count and document the added/removed properties.",
        5, allEnums.length );
  }

}
