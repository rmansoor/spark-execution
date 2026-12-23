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

import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.junit.Before;
import org.junit.Test;
import org.mockito.MockitoAnnotations;
import org.pentaho.di.core.database.DatabaseInterface;
import org.pentaho.di.core.exception.KettleDatabaseException;
import org.pentaho.di.core.parameters.UnknownParamException;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.tableinput.TableInputMeta;

import java.util.Properties;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;


public class TableInputSparkOperationTest extends BaseSparkTest {

  private String hostVariable = "${MYSQL_HOST}";
  private String portVariable = "${MYSQL_PORT}";
  private String databaseVariable = "${MYSQL_DATABASE}";

  private String userVariable = "${MYSQL_USER}";
  private String passVariable = "${MYSQL_PASS}";


  @Before
  public void setUp() {
    MockitoAnnotations.initMocks( this );
  }

  @Test
  public void createProperties() {
    String fakeDriver = "FakeDriver";
    String fakeUser = "FakeUser";
    String fakePassword = "FakePassword";
    DatabaseInterface mockDatabase = mock( DatabaseInterface.class );

    TransMeta transMeta = new TransMeta();
    transMeta.setVariable( "MYSQL_USER", fakeUser );
    transMeta.setVariable( "MYSQL_PASS", fakePassword );

    when( mockDatabase.getDriverClass() ).thenReturn( fakeDriver );
    when( mockDatabase.getUsername() ).thenReturn( userVariable );
    when( mockDatabase.getPassword() ).thenReturn( passVariable );
    Properties props = TableInputSparkOperation.createProperties( transMeta, mockDatabase );

    assertEquals( props.getProperty( "driver" ), fakeDriver );
    assertEquals( props.getProperty( "user" ), fakeUser );
    assertEquals( fakePassword, props.getProperty( "password" ) );
  }

  @Test
  public void createJdbcUrl() throws KettleDatabaseException {
    DatabaseInterface mockDatabase = mock( DatabaseInterface.class );

    String hostName = "fakehost.ru";
    String portNumber = "1252";
    String databaseName = "faketest";

    TransMeta transMeta = new TransMeta();
    transMeta.setVariable( "MYSQL_HOST", hostName );
    transMeta.setVariable( "MYSQL_PORT", portNumber );
    transMeta.setVariable( "MYSQL_DATABASE", databaseName );

    when( mockDatabase.getHostname() ).thenReturn( hostVariable );
    when( mockDatabase.getDatabasePortNumberString() ).thenReturn( portVariable );
    when( mockDatabase.getDatabaseName() ).thenReturn( databaseVariable );

    when( mockDatabase.getURL( anyString(), anyString(), anyString() ) )
      .thenAnswer( invocation -> {
        String aHostName = invocation.getArgument( 0 );
        String aPortNumber = invocation.getArgument( 1 );
        String aDatabaseName = invocation.getArgument( 2 );
        return "jdbc:postgresql://" + aHostName + ":" + aPortNumber  + "/" + aDatabaseName;
      } );

    String excepted = "jdbc:postgresql://" + hostName + ":" + portNumber + "/" + databaseName;
    String jdbcUrl = TableInputSparkOperation.createJdbcUrl( transMeta, mockDatabase );
    assertEquals( excepted, jdbcUrl );
  }

  @Test
  public void createImpalaJdbcUrl() throws KettleDatabaseException {
    DatabaseInterface mockDatabase = mock( DatabaseInterface.class );
    String hostName = "fakehost.ru";
    String portNumber = "1252";
    String databaseName = "faketest";

    TransMeta transMeta = new TransMeta();
    transMeta.setVariable( "MYSQL_HOST", hostName );
    transMeta.setVariable( "MYSQL_PORT", portNumber );
    transMeta.setVariable( "MYSQL_DATABASE", databaseName );

    when( mockDatabase.getHostname() ).thenReturn( hostVariable );
    when( mockDatabase.getDatabasePortNumberString() ).thenReturn( portVariable );
    when( mockDatabase.getDatabaseName() ).thenReturn( databaseVariable );

    when( mockDatabase.getURL( anyString(), anyString(), anyString() ) )
      .thenAnswer( invocation -> {
        String aHostName = invocation.getArgument( 0 );
        String aPortNumber = invocation.getArgument( 1 );
        String aDatabaseName = invocation.getArgument( 2 );
        return "jdbc:postgresql://" + aHostName + ":" + aPortNumber  + "/" + aDatabaseName;
      } );

    Properties props = new Properties();
    props.setProperty( "EXTRA_OPTION_IMPALA.KrbHostFQDN", hostName );
    props.setProperty( "EXTRA_OPTION_IMPALA.KrbServiceName", "impala" );
    String jdbcUrl = TableInputSparkOperation.createJdbcUrl( transMeta, mockDatabase );
    String impalaUrl = TableInputSparkOperation.createImpalaJdbcUrl( jdbcUrl, props );

    String expected = "jdbc:postgresql://" + hostName + ":" + portNumber + "/" + databaseName + ";KrbHostFQDN="
      + hostName + ";KrbServiceName=impala";

    assertEquals( expected, impalaUrl );
  }

  @Test
  public void buildSqlStringGoPath() throws UnknownParamException {
    TableInputMeta ftim = mock( TableInputMeta.class );
    String sql = "SELECT * FROM FOO";
    when( ftim.getSQL() ).thenReturn( sql );
    when( ftim.isVariableReplacementActive() ).thenReturn( false );
    when( ftim.getRowLimit() ).thenReturn( "0" );
    String result = TableInputSparkOperation.buildSqlString( ftim );
    assertEquals( sql, result );
  }

  @Test
  public void buildSqlStringLimit() throws UnknownParamException {
    TableInputMeta ftim = mock( TableInputMeta.class );
    String sql = "SELECT * FROM FOO";
    when( ftim.getSQL() ).thenReturn( sql );
    when( ftim.isVariableReplacementActive() ).thenReturn( false );
    when( ftim.getRowLimit() ).thenReturn( "10" );
    String expected = sql + " LIMIT 10";
    String result = TableInputSparkOperation.buildSqlString( ftim );
    assertEquals( expected, result );
  }

  @Test
  public void buildOracleSqlString() {
    TableInputMeta ftim = mock( TableInputMeta.class );
    String sql = "SELECT * FROM FOO";
    when( ftim.getSQL() ).thenReturn( sql );
    when( ftim.isVariableReplacementActive() ).thenReturn( false );
    when( ftim.getRowLimit() ).thenReturn( "10" );
    String expected = "( SELECT * FROM ( SELECT * FROM FOO ) WHERE ROWNUM <= 10 )";
    String result = TableInputSparkOperation.buildOracleSqlString( ftim );
    assertEquals( expected, result );
  }

  @Test
  public void buildSqlStringSubstitutionNotSelected() throws UnknownParamException {
    TableInputMeta ftim = mock( TableInputMeta.class );
    StepMeta stm = mock( StepMeta.class );
    TransMeta ptm = mock( TransMeta.class );
    String sql = "SELECT ${VAR_ONE} FROM FOO";

    when( ftim.getSQL() ).thenReturn( sql );
    when( ftim.isVariableReplacementActive() ).thenReturn( false );
    when( ftim.getRowLimit() ).thenReturn( "0" );
    when( ftim.getParentStepMeta() ).thenReturn( stm );
    when( stm.getParentTransMeta() ).thenReturn( ptm );
    when( ptm.getVariable( "VAR_ONE" ) ).thenReturn( "VALUE_ONE" );

    String result = TableInputSparkOperation.buildSqlString( ftim );
    assertEquals( sql, result );
  }

  @Test
  public void buildSqlStringSubstitutionSelected() throws UnknownParamException {
    TableInputMeta ftim = mock( TableInputMeta.class );
    StepMeta stm = mock( StepMeta.class );
    TransMeta ptm = mock( TransMeta.class );
    String sql = "SELECT ${VAR_ONE} FROM FOO";

    when( ftim.getSQL() ).thenReturn( sql );
    when( ftim.isVariableReplacementActive() ).thenReturn( true );
    when( ftim.getRowLimit() ).thenReturn( "0" );
    when( ftim.getParentStepMeta() ).thenReturn( stm );
    when( stm.getParentTransMeta() ).thenReturn( ptm );
    when( ptm.getVariable( "VAR_ONE" ) ).thenReturn( "VALUE_ONE" );

    String expected = sql.replace( "${VAR_ONE}", "VALUE_ONE" );
    String result = TableInputSparkOperation.buildSqlString( ftim );
    assertEquals( expected, result );
  }

  @Test
  public void buildSqlMultipleStringSubstitution() throws UnknownParamException {
    TableInputMeta ftim = mock( TableInputMeta.class );
    StepMeta stm = mock( StepMeta.class );
    TransMeta ptm = mock( TransMeta.class );
    String sql = "SELECT ${VAR_ONE} FROM FOO WHERE ${VAR_TWO} <> ${VAR_THREE}";

    when( ftim.getSQL() ).thenReturn( sql );
    when( ftim.isVariableReplacementActive() ).thenReturn( true );
    when( ftim.getRowLimit() ).thenReturn( "0" );
    when( ftim.getParentStepMeta() ).thenReturn( stm );
    when( stm.getParentTransMeta() ).thenReturn( ptm );
    when( ptm.getVariable( "VAR_ONE" ) ).thenReturn( "VALUE_ONE" );
    when( ptm.getVariable( "VAR_TWO" ) ).thenReturn( "VALUE_TWO" );
    when( ptm.getVariable( "VAR_THREE" ) ).thenReturn( "VALUE_THREE" );

    String expected = sql.replace( "${VAR_ONE}", "VALUE_ONE" );
    expected = expected.replace( "${VAR_TWO}", "VALUE_TWO" );
    expected = expected.replace( "${VAR_THREE}", "VALUE_THREE" );

    String result = TableInputSparkOperation.buildSqlString( ftim );
    assertEquals( expected, result );
  }

  @Test
  public void buildAll() throws UnknownParamException {
    TableInputMeta ftim = mock( TableInputMeta.class );
    StepMeta stm = mock( StepMeta.class );
    TransMeta ptm = mock( TransMeta.class );
    String sql = "SELECT ${VAR_ONE} FROM FOO WHERE ${VAR_TWO} <> ${VAR_THREE}";

    when( ftim.getSQL() ).thenReturn( sql );
    when( ftim.isVariableReplacementActive() ).thenReturn( true );
    when( ftim.getRowLimit() ).thenReturn( "100" );
    when( ftim.getParentStepMeta() ).thenReturn( stm );
    when( stm.getParentTransMeta() ).thenReturn( ptm );
    when( ptm.getVariable( "VAR_ONE" ) ).thenReturn( "VALUE_ONE" );
    when( ptm.getVariable( "VAR_TWO" ) ).thenReturn( "VALUE_TWO" );
    when( ptm.getVariable( "VAR_THREE" ) ).thenReturn( "VALUE_THREE" );

    String expected = sql.replace( "${VAR_ONE}", "VALUE_ONE" );
    expected = expected.replace( "${VAR_TWO}", "VALUE_TWO" );
    expected = expected.replace( "${VAR_THREE}", "VALUE_THREE" );
    expected += " LIMIT 100";

    String result = TableInputSparkOperation.buildSqlString( ftim );
    assertEquals( expected, result );
  }

  @Test
  public void testApply() throws Throwable {

    Subscriber subscriber = mock( Subscriber.class );
    when( pluginRegistry.getOperationFactoryByStepId( "TableInput" ) )
      .thenReturn( TableInputSparkOperation.factory() );

    TransMeta transMeta = getTransMeta( "simpleTableInput.ktr" );
    Transformation transformation = TransMetaConverter.convert( transMeta );

    String stepId = "Table Input";
    Operation operation = new Operation( stepId, (org.pentaho.di.engine.model.Transformation) transformation );

    TableInputSparkOperation tableInputSparkOperation =
      (TableInputSparkOperation) TableInputSparkOperation.factory().getOperation(
        operation, transformation, transMeta.findStep( stepId ), javaSparkContext, executionContext );
    TableInputSparkOperation tableInputSparkOperationSpy = spy( tableInputSparkOperation );

    doReturn( new MetricsAccumulator( javaSparkContext, "operationID" ) ).when( subscriber ).getMetricsAccumulator();
    doReturn( null ).when( tableInputSparkOperationSpy ).applyGenericJdbcTableActions( any( TableInputMeta.class ) );

    tableInputSparkOperationSpy.apply( subscriber );

    verify( subscriber, times( 1 ) ).setDatasetOutput( (Dataset<Row>) isNull() );
  }
}
