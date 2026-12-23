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

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.hamcrest.Matchers;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.database.DatabaseMeta;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.steps.tableoutput.TableOutputMeta;

import java.util.Properties;

import static com.pentaho.di.engine.spark.impl.ops.util.TableOutputActionImpl.DRIVER_PROPERTY;
import static com.pentaho.di.engine.spark.impl.ops.util.TableOutputActionImpl.PWD_PROPERTY;
import static com.pentaho.di.engine.spark.impl.ops.util.TableOutputActionImpl.USER_PROPERTY;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class TableOutputActionImplTest {
  private final String stubUser = "stubUser";
  private final String stubPassword = "stubPassword";
  private final String stubDriver = "stubDriver";
  @Mock
  TableOutputMeta outputMeta;
  @Mock
  DatabaseMeta databaseMeta;
  @Mock
  Dataset<Row> rowDataset;
  @Mock
  TransMeta mockTransMeta;
  private TableOutputActionImpl testTableOutputAction;
  private Properties stubProps;

  @Before
  public void setup() throws Exception {
    KettleEnvironment.init();
    MockitoAnnotations.initMocks( this );
    this.stubProps = stubProps();
    when( outputMeta.getDatabaseMeta() ).thenReturn( databaseMeta );
    when( databaseMeta.getConnectionProperties() ).thenReturn( stubProps );
    testTableOutputAction = new TableOutputActionImpl( mockTransMeta, outputMeta );
  }

  @Test
  public void testInsertIntoTableThrowsException() {
    when( databaseMeta.getUsername() ).thenReturn( stubUser );
    //    when( databaseMeta.getPassword() ).thenReturn( stubPassword );
    //    when( databaseMeta.getDriverClass() ).thenReturn( stubDriver );
    //
    //    when( databaseMeta.getURL() ).thenThrow( new KettleDatabaseException() );

    assertThrows( Exception.class, () -> testTableOutputAction.insertIntoTable( "stubTableName", rowDataset ) );
  }

  @Test
  public void testAddConnectionProperties() {
    Properties properties = new Properties();

    TransMeta transMeta = new TransMeta();
    transMeta.setVariable( "MYSQL_USER", "stubUser" );
    transMeta.setVariable( "MYSQL_PASS", stubPassword );

    when( databaseMeta.getUsername() ).thenReturn( "${MYSQL_USER}" );
    when( databaseMeta.getPassword() ).thenReturn( "${MYSQL_PASS}" );
    when( databaseMeta.getDriverClass() ).thenReturn( stubDriver );

    TableOutputActionImpl action = new TableOutputActionImpl( transMeta, outputMeta );
    action.addConnectionProperties( databaseMeta, properties );

    assertThat( properties.getProperty( USER_PROPERTY ), Matchers.equalTo( stubUser ) );
    assertThat( properties.getProperty( PWD_PROPERTY ), Matchers.equalTo( stubPassword ) );
    assertThat( properties.getProperty( DRIVER_PROPERTY ), Matchers.equalTo( stubDriver ) );
  }

  @Test
  public void testColumnNameConstruction() {
    String tableName = "StubTable";
    String columnName = "StubColumn";

    String test = testTableOutputAction.constructColumnName( tableName, columnName );

    assertEquals( test, columnName );
  }

  private Properties stubProps() {
    return new Properties();
  }
}
