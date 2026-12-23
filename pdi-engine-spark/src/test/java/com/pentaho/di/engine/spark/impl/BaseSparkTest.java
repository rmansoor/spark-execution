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

package com.pentaho.di.engine.spark.impl;

import com.pentaho.di.engine.spark.impl.execution.AbstractSparkTest;
import com.pentaho.di.engine.spark.test.PdiSparkEngineTestUtil;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import org.junit.Before;
import org.pentaho.di.core.KettleEnvironment;

public class BaseSparkTest extends AbstractSparkTest {
  private final String HADOOP_FILE_INPUT_PLUGIN = "HadoopFileInputPlugin";
  private final String TEXT_FILE_INPUT_PLUGIN = "TextFileInput";
  private final String HADOOP_FILE_OUTPUT_PLUGIN = "HadoopFileOutputPlugin";
  private final String TEXT_FILE_OUTPUT_PLUGIN = "TextFileOutput";

  @Before public void before() throws Exception {
    KettleEnvironment.init();
    Util.overridePlugin( HADOOP_FILE_INPUT_PLUGIN, TEXT_FILE_INPUT_PLUGIN );
    Util.overridePlugin( HADOOP_FILE_OUTPUT_PLUGIN, TEXT_FILE_OUTPUT_PLUGIN );
  }
}
