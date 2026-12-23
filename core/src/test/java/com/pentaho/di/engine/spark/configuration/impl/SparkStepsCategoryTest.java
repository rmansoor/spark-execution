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

import com.pentaho.di.engine.spark.util.SparkStepsCategory;
import org.junit.Test;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class SparkStepsCategoryTest {
  @Test
  public void testIsParallelSafe() {
    assertFalse( SparkStepsCategory.isParallelSafe( "CsvInput" ) );
    assertFalse( SparkStepsCategory.isParallelSafe( "ExcelInput" ) );
    assertFalse( SparkStepsCategory.isParallelSafe( "JsonOutput" ) );
    assertTrue( SparkStepsCategory.isParallelSafe( "FilterRows" ) );
    assertTrue( SparkStepsCategory.isParallelSafe( "TableInput" ) );
    assertTrue( SparkStepsCategory.isParallelSafe( "WriteToLog" ) );
    assertTrue( SparkStepsCategory.isParallelSafe( "filterrows" ) ); // lowercase
    assertTrue( SparkStepsCategory.isParallelSafe( "tableinput" ) ); // uppercase
  }

  @Test
  public void testIsSparkAware() {
    assertTrue( SparkStepsCategory.isSparkAware( "FilterRows" ) );
    assertTrue( SparkStepsCategory.isSparkAware( "GroupBy" ) );
    assertTrue( SparkStepsCategory.isSparkAware( "TableOutput" ) );
    assertFalse( SparkStepsCategory.isSparkAware( "JsonOutput" ) );
    assertFalse( SparkStepsCategory.isSparkAware( "ExcelOutput" ) );
    assertFalse( SparkStepsCategory.isSparkAware( "XMLInputStream" ) );
    assertTrue( SparkStepsCategory.isSparkAware( "filterrows" ) ); // lowercase
    assertTrue( SparkStepsCategory.isSparkAware( "GROUPBY" ) ); // uppercase
  }
}
