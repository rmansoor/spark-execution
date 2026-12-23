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

import com.google.common.collect.ImmutableList;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.database.Database;
import org.pentaho.di.core.database.DatabaseMeta;
import org.pentaho.di.core.exception.KettleMissingPluginsException;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.core.exception.KettleXMLException;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.tableoutput.TableOutputMeta;

import java.io.File;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Optional;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

@RunWith( MockitoJUnitRunner.class )
public class TableOutputSparkOperationTest extends BaseSparkTest {

  @Mock( serializable = true )
  private ExecutionContext executionContext;

  @Mock( serializable = true )
  private MetricsAccumulator metricsAccumulator;

  public static DatabaseMeta newH2Db( String dbName, String... statements ) throws Exception {
    String dbDir = "./target/test-db/" + dbName;
    File file = new File( dbDir + ".h2.db" );
    if ( file.exists() ) {
      file.delete();
    }
    DatabaseMeta dbMeta = new DatabaseMeta( "myh2", "H2", "Native", null, dbDir, null, "sa", null );
    Database db = new Database( null, dbMeta );
    db.connect();
    for ( String stmt : statements ) {
      db.execStatement( stmt );
    }
    db.disconnect();
    return dbMeta;
  }

  @Before public void before() throws Exception {
    UserGroupInformation.setLoginUser( UserGroupInformation.createRemoteUser( "STUB_USER" ) );
    super.before();

  }

  @Test
  public void testExistingIncorrectTableThrowsException() throws Exception {
    try ( MockedStatic<OperationErrorEvent> operationErrorEventMockedStatic = Mockito.mockStatic(
      OperationErrorEvent.class ) ) {

      newH2Db( "tableOutput",
        "drop table if exists gdp_small",
        "create table gdp_small(\"Other\" varchar(50), \"Code\" varchar(50), \"Year\" integer, \"Value\" double)" );
      try {
        runTableOut( "tableOut.ktr" );
      } catch ( Exception e ) {
        assertTrue(
          e.getCause().getMessage().startsWith(
            "Column Name not found; SQL statement:\n"
              + "INSERT INTO gdp_small (\"Name\",\"Code\",\"Year\",\"Value\") VALUES (?,?,?,?)" ) );
        return;
      }
      operationErrorEventMockedStatic.verify( () ->
        OperationErrorEvent.sendEvent( any( JavaSparkContext.class ), any( String.class ), any( Throwable.class ) ) );
    }
  }

  @Test
  public void testPopulatesTableUsingDatabaseFields() throws Exception {
    DatabaseMeta databaseMeta = newH2Db( "tableOutput",
      "drop table if exists gdp_small",
      "create table gdp_small(\"Name\" varchar(50), \"Code\" varchar(50), \"Year\" integer, \"Value\" double)",
      "insert into gdp_small(\"Name\",\"Code\",\"Year\",\"Value\") values('none','n',1,1)" );

    runTableOut( "tableOut.ktr" );
    Database database = new Database( databaseMeta );
    database.connect();
    try ( Connection conn = database.getConnection();
          Statement stmt = conn.createStatement();
          ResultSet rs = stmt
            .executeQuery( "select \"Name\",\"Code\",\"Year\",\"Value\" from gdp_small order by \"Name\"" ) ) {
      rs.next();
      assertGdpRow( rs, "Belarus", "BEL", 4000L, 1111.1 );
      rs.next();
      assertGdpRow( rs, "Portugal", "PORT", 3000L, 54.321 );
      rs.next();
      assertGdpRow( rs, "United States", "USA", 2000L, 12.345 );
      assertFalse( rs.next() );
    }
    runTableOut( "tableOutNoTruncate.ktr" );
    database.connect();
    try ( Connection conn = database.getConnection();
          Statement stmt = conn.createStatement();
          ResultSet rs = stmt
            .executeQuery( "select \"Name\",\"Code\",\"Year\",\"Value\" from gdp_small order by \"Name\"" ) ) {
      rs.next();
      rs.next();
      assertGdpRow( rs, "Belarus", "BEL", 4000L, 1111.1 );
      rs.next();
      rs.next();
      assertGdpRow( rs, "Portugal", "PORT", 3000L, 54.321 );
      rs.next();
      rs.next();
      assertGdpRow( rs, "United States", "USA", 2000L, 12.345 );
      assertFalse( rs.next() );
    }
  }

  @Test
  public void testTableOutWithSchemaNoDatabaseFields() throws Exception {
    DatabaseMeta databaseMeta = newH2Db( "tableOutput",
      "drop schema if exists other cascade",
      "create schema other",
      "create table other.gdp_small(\"Country_Name\" varchar(50), \"Country_Code\" varchar(50), \"Year\" integer, "
        + "\"Value\" double)" );

    runTableOut( "tableOutWithSchema.ktr" );
    Database database = new Database( databaseMeta );
    database.connect();
    try ( Connection conn = database.getConnection();
          Statement stmt = conn.createStatement();
          ResultSet rs = stmt.executeQuery(
            "select \"Country_Name\",\"Country_Code\",\"Year\",\"Value\" from other.gdp_small order by "
              + "\"Country_Name\"" ) ) {
      rs.next();
      assertGdpRow( rs, "Belarus", "BEL", 4000L, 1111.1 );
      rs.next();
      assertGdpRow( rs, "Portugal", "PORT", 3000L, 54.321 );
      rs.next();
      assertGdpRow( rs, "United States", "USA", 2000L, 12.345 );
      assertFalse( rs.next() );
    }
  }

  @Test
  public void testTableOutputCanRemoveFields() throws Exception {
    DatabaseMeta databaseMeta = newH2Db( "tableOutput",
      "drop table if exists gdp_trim",
      "create table gdp_trim(\"Name\" varchar(50), \"Value\" double)" );
    runTableOut( "tableOutRemoveFields.ktr" );
    Database database = new Database( databaseMeta );
    database.connect();
    try ( Connection conn = database.getConnection();
          Statement stmt = conn.createStatement();
          ResultSet rs = stmt.executeQuery(
            "select * from gdp_trim order by \"Name\"" ) ) {
      rs.next();
      assertEquals( 2, rs.getMetaData().getColumnCount() );
      assertEquals( "Belarus", rs.getString( 1 ) );
      assertEquals( 1111.1, rs.getDouble( 2 ), 0 );
      rs.next();
      assertEquals( "Portugal", rs.getString( 1 ) );
      assertEquals( 54.321, rs.getDouble( 2 ), 0 );
      rs.next();
      assertEquals( "United States", rs.getString( 1 ) );
      assertEquals( 12.345, rs.getDouble( 2 ), 0 );
      assertFalse( rs.next() );
    }
  }

  @Test
  public void testSetOutputIsCalled() throws Exception {
    TransMeta transMeta = getTransMeta( "tableOut.ktr" );
    String id = "Table output";

    RowMetaInterface rowMeta = MetaHelper.getRowMeta( transMeta, id );

    DatabaseMeta databaseMeta = newH2Db( "tableOutput",
      "drop table if exists gdp_small",
      "create table gdp_small(\"Name\" varchar(50), \"Code\" varchar(50), \"Year\" integer, \"Value\" double)",
      "insert into gdp_small(\"Name\",\"Code\",\"Year\",\"Value\") values('none','n',1,1)" );
    String ktrName = "tableOut.ktr";

    SparkOperation mockOperation = stubSparkOperation( ktrName );
    Subscriber subscriber = mock( Subscriber.class );
    JavaRDD<Row> javaRDD = stubRDD( ktrName );
    Dataset<Row> dataset = this.sparkSession.createDataset( javaRDD.rdd(),
      Encoders.row( new StructTypeMapper( rowMeta ).schema() ) );
    when( subscriber.getDatasetInput() ).thenReturn( Optional.of( dataset ) );
    mockOperation.apply( subscriber );

    verify( subscriber, times( 1 ) ).setDatasetOutput( (Dataset<Row>) any() );
  }

  @Test
  public void testFetchTableValid() throws Exception {

    Operation operation = mock( Operation.class );
    when( operation.getId() ).thenReturn( "dummy" );

    TransMeta transMeta = getTransMeta( "tableOut.ktr" );
    StepMeta stepMeta = transMeta.findStep( "Table output" );

    TableOutputSparkOperation op = new TableOutputSparkOperation( operation, null, stepMeta, null, null );
    op.fetchTable();
  }

  @Test
  public void testFetchTableNull() throws Exception {
    Operation operation = mock( Operation.class );
    when( operation.getId() ).thenReturn( "dummy" );

    TransMeta transMeta = getTransMeta( "tableOut.ktr" );
    StepMeta stepMeta = transMeta.findStep( "Table output" );

    try {
      // Set table name to 'null'
      ( (TableOutputMeta) stepMeta.getStepMetaInterface() ).setTableName( null );
      TableOutputSparkOperation op = new TableOutputSparkOperation( operation, null, stepMeta, null, null );
      op.fetchTable();
    } catch ( Exception e ) {
      assertThat( e.getMessage(), equalTo( "The tablename is not defined (empty)" ) );
    }

    try {
      // Set table name to 'empty'
      ( (TableOutputMeta) stepMeta.getStepMetaInterface() ).setTableName( "" );
      TableOutputSparkOperation op = new TableOutputSparkOperation( operation, null, stepMeta, null, null );
      op.fetchTable();
    } catch ( Exception e ) {
      assertThat( e.getMessage(), equalTo( "The tablename is not defined (empty)" ) );
    }

  }

  private void runTableOut( String ktrName )
    throws KettleXMLException, KettleMissingPluginsException, KettlePluginException {
    TransMeta transMeta = getTransMeta( ktrName );
    String id = "Table output";

    RowMetaInterface rowMeta = MetaHelper.getRowMeta( transMeta, id );

    SparkOperation sparkOperation = stubSparkOperation( ktrName );
    Subscriber subscriber = mock( Subscriber.class, withSettings().serializable() );
    JavaRDD<Row> javaRDD = stubRDD( ktrName );
    Dataset<Row> dataset = this.sparkSession.createDataset( javaRDD.rdd(),
      Encoders.row( new StructTypeMapper( rowMeta ).schema() ) );
    when( subscriber.getDatasetInput() ).thenReturn( Optional.of( dataset ) );
    sparkOperation.apply( subscriber );
  }

  private JavaRDD<Row> stubRDD( String ktrName ) throws KettleXMLException, KettleMissingPluginsException {
    TransMeta transMeta = getTransMeta( ktrName );
    String id = "Table output";

    RowMetaInterface rowMeta = MetaHelper.getRowMeta( transMeta, id );
    Row us = new KettleRow( rowMeta, new Object[] { "United States", "USA", 2000L, 12.345 } );
    Row port = new KettleRow( rowMeta, new Object[] { "Portugal", "PORT", 3000L, 54.321 } );
    Row belarus = new KettleRow( rowMeta, new Object[] { "Belarus", "BEL", 4000L, 1111.1 } );
    return javaSparkContext.parallelize( ImmutableList.of( us, port, belarus ) );
  }

  private SparkOperation stubSparkOperation( String testKtrName )
    throws KettlePluginException, KettleXMLException, KettleMissingPluginsException {
    TransMeta transMeta = getTransMeta( testKtrName );
    Transformation transformation = TransMetaConverter.convert( transMeta );
    String id = "Table output";
    Operation operation = new Operation( id, (org.pentaho.di.engine.model.Transformation) transformation );

    return TableOutputSparkOperation.factory()
      .getOperation( operation, transformation, transMeta.findStep( id ), javaSparkContext, executionContext );
  }

  private void assertGdpRow( ResultSet rs, String name, String code, long year, double value ) throws SQLException {
    assertEquals( name, rs.getString( 1 ) );
    assertEquals( code, rs.getString( 2 ) );
    assertEquals( year, rs.getLong( 3 ) );
    assertEquals( value, rs.getDouble( 4 ), 0 );
  }
}
