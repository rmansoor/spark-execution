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

import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.database.DatabaseInterface;
import org.pentaho.di.core.database.DatabaseMeta;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.steps.tableoutput.TableOutputMeta;

import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class TableOutputActionFactoryTest {
  @Mock
  TableOutputMeta tableOutputMeta;

  @Mock
  DatabaseMeta databaseMeta;

  @Mock
  DatabaseInterface databaseInterface;

  @Mock
  JavaSparkContext sparkContext;

  @Mock
  HiveTableOutputActionImpl hiveTableOutputAction;

  @Mock
  TableOutputWarehouseActionImpl tableOutputWarehouseActionImpl;

  @Mock
  ImpalaTableOutputActionImpl impalaTableOutputAction;

  @Mock
  TableOutputActionImpl tableOutputAction;

  @Mock
  TransMeta transMeta;

  @Before
  public void setup() {
    MockitoAnnotations.initMocks( this );
    when( tableOutputMeta.getDatabaseMeta() ).thenReturn( databaseMeta );
    when( databaseMeta.getDatabaseInterface() ).thenReturn( databaseInterface );
  }

  @Test
  public void testCreateHiveOutputAction() throws Exception {
    when( databaseInterface.getPluginId() ).thenReturn( "HIVE2" );

    try ( MockedStatic<SparkSession> sparkSessionMockedStatic = Mockito.mockStatic( SparkSession.class ) ) {
      SparkSession.Builder mockBuilder = mock( SparkSession.Builder.class );
      sparkSessionMockedStatic.when( SparkSession::builder ).thenReturn( mockBuilder );
      SparkSession mockSparkSession = mock( SparkSession.class );
      when( mockBuilder.getOrCreate() ).thenReturn( mockSparkSession );
      when( mockBuilder.appName( anyString() ) ).thenReturn( mockBuilder );
      TableOutputAction testOutput = TableOutputActionFactory.createTableOutputAction( transMeta, tableOutputMeta );

      assertTrue( testOutput instanceof HiveTableOutputActionImpl );
    }
  }

  @Test
  public void testCreateTableOutputWarehouseActionImpl() throws Exception {
    when( databaseInterface.getPluginId() ).thenReturn( "HIVEWAREHOUSE" );

    TableOutputAction testOutput = TableOutputActionFactory.createTableOutputAction( transMeta, tableOutputMeta );

    assertTrue( testOutput instanceof TableOutputWarehouseActionImpl );
  }

  @Test
  public void testImpalaTableOutputActionImpl() throws Exception {
    when( databaseInterface.getPluginId() ).thenReturn( "IMPALASIMBA" );

    try ( MockedStatic<SparkSession> sparkSessionMockedStatic = Mockito.mockStatic( SparkSession.class ) ) {
      SparkSession.Builder mockBuilder = mock( SparkSession.Builder.class );
      sparkSessionMockedStatic.when( SparkSession::builder ).thenReturn( mockBuilder );
      SparkSession mockSparkSession = mock( SparkSession.class );
      when( mockBuilder.getOrCreate() ).thenReturn( mockSparkSession );
      when( mockBuilder.appName( anyString() ) ).thenReturn( mockBuilder );
      TableOutputAction testOutput = TableOutputActionFactory.createTableOutputAction( transMeta, tableOutputMeta );

      assertTrue( testOutput instanceof ImpalaTableOutputActionImpl );
    }
  }

  @Test
  public void testCreateRDBMSOutputAction() throws Exception {
    when( databaseInterface.getPluginId() ).thenReturn( "ANYTHING ELSE BUT HIVE2" );

    TableOutputAction testOutput = TableOutputActionFactory.createTableOutputAction( transMeta, tableOutputMeta );

    assertTrue( testOutput instanceof TableOutputActionImpl );
  }
}
