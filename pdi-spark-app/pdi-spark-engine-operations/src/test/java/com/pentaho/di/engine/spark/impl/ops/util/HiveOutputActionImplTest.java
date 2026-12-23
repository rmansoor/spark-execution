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

package com.pentaho.di.engine.spark.impl.ops.util;

import com.pentaho.di.engine.spark.impl.test.PdiSparkEngineOpsTestUtil;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Answers;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.exception.KettleDatabaseException;

import java.io.IOException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

@RunWith( MockitoJUnitRunner.class )
public class HiveOutputActionImplTest {
  @Mock
  SparkSession sparkSession;
  @Mock
  JavaSparkContext sparkContext;
  @Mock
  SparkConf sparkConf;
  @Mock( answer = Answers.RETURNS_DEEP_STUBS )
  SparkSession.Builder builder;
  @Mock
  Dataset<Row> rowDataset;
  private HiveTableOutputActionImpl testHiveOutputAction;

  @Before
  public void setup() {
    UserGroupInformation.setLoginUser( UserGroupInformation.createRemoteUser( "STUB_USER" ) );
    sparkSession = PdiSparkEngineOpsTestUtil.configureWithDefaults( SparkSession.builder() )
        .appName( "SparkDriver" )
        .config( "hive.metastore.uris", "hive2://localhost:9083" )
        .enableHiveSupport()
      .getOrCreate();

    testHiveOutputAction = new HiveTableOutputActionImpl();
  }

  @After
  public void after() throws IOException {
    PdiSparkEngineOpsTestUtil.close( sparkSession, null );
    sparkSession = null;
  }

  @Test
  public void testTruncateTableThrowsException() {
    assertThrows( KettleDatabaseException.class, () -> testHiveOutputAction.truncateTable( null ) );
  }

  @Test
  public void testInsertIntoTableThrowsException() {
    assertThrows( KettleDatabaseException.class, () -> testHiveOutputAction.insertIntoTable( "stubTableName", null ) );
  }

  @Test
  public void testColumnNameConstruction() {
    String tableName = "StubTable";
    String columnName = "StubColumn";

    String test = testHiveOutputAction.constructColumnName( tableName, columnName );

    assertEquals( test, tableName + "." + columnName );
  }
}
