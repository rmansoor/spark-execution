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

import com.crosswalkdata.di.trans.steps.lakehouse.DeltaTableInputMeta;
import com.crosswalkdata.di.trans.steps.lakehouse.DeltaTableOutputMeta;
import com.crosswalkdata.di.trans.steps.lakehouse.LakehouseField;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import io.delta.tables.DeltaTable;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.ArgumentCaptor;
import org.pentaho.di.core.plugins.PluginRegistry;
import org.pentaho.di.core.plugins.StepPluginType;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.TransHopMeta;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.step.StepMetaInterface;
import org.pentaho.di.trans.steps.datagrid.DataGridMeta;
import org.pentaho.di.trans.steps.dummytrans.DummyTransMeta;

import java.io.File;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Delta Table Input and Output on a local Spark session with Delta tables in a temporary folder. */
public class DeltaTableSparkOperationTest extends BaseSparkTest {

  @ClassRule public static TemporaryFolder warehouse = new TemporaryFolder();
  @Rule public TemporaryFolder tmp = new TemporaryFolder();

  private static final String[] PROPS = { "spark.sql.extensions", "spark.sql.catalog.spark_catalog",
    "spark.sql.warehouse.dir" };

  /** Spark reads spark.* system properties when it builds the session, so the session gets Delta's catalog. */
  @BeforeClass
  public static void deltaSession() {
    System.setProperty( PROPS[ 0 ], "io.delta.sql.DeltaSparkSessionExtension" );
    System.setProperty( PROPS[ 1 ], "org.apache.spark.sql.delta.catalog.DeltaCatalog" );
    System.setProperty( PROPS[ 2 ], warehouse.getRoot().getAbsolutePath() );
  }

  @AfterClass
  public static void plainSession() {
    Arrays.stream( PROPS ).forEach( System::clearProperty );
  }

  @Before
  public void registerSteps() throws Exception {
    register( DeltaTableInputMeta.STEP_ID, DeltaTableInputMeta.class );
    register( DeltaTableOutputMeta.STEP_ID, DeltaTableOutputMeta.class );
    when( pluginRegistry.getOperationFactoryByStepId( DeltaTableInputMeta.STEP_ID ) )
      .thenReturn( DeltaTableInputSparkOperation.factory() );
    when( pluginRegistry.getOperationFactoryByStepId( DeltaTableOutputMeta.STEP_ID ) )
      .thenReturn( DeltaTableOutputSparkOperation.factory() );
    doAnswer( runRunnable() ).when( subscriber ).registerDriverAction( any( Runnable.class ) );
    when( subscriber.getExpectedOutputs() ).thenReturn( Collections.emptySet() );
  }

  private static void register( String id, Class<?> metaClass ) throws Exception {
    PluginRegistry registry = PluginRegistry.getInstance();
    if ( registry.findPluginWithId( StepPluginType.class, id ) != null ) {
      return;
    }
    registry.registerPlugin( StepPluginType.class, new org.pentaho.di.core.plugins.Plugin( new String[] { id },
      StepPluginType.class, StepMetaInterface.class, "Lakehouse", id, id, null, false, false,
      Map.of( StepMetaInterface.class, metaClass.getName() ), new ArrayList<>(), null, null ) );
  }

  // ---------- helpers ----------

  private static final StructType ROWS = new StructType()
    .add( "id", DataTypes.LongType ).add( "name", DataTypes.StringType ).add( "amount", DataTypes.DoubleType )
    .add( "day", DataTypes.TimestampType );

  private static Timestamp day( int d ) {
    return Timestamp.valueOf( String.format( "2026-12-%02d 00:00:00", d ) );
  }

  private Dataset<Row> rows( int from, int to ) {
    List<Row> rows = IntStream.range( from, to )
      .mapToObj( i -> RowFactory.create( (long) i, "n" + i, i * 1.5, day( 1 + i % 3 ) ) )
      .collect( Collectors.toList() );
    return sparkSession.createDataFrame( rows, ROWS );
  }

  /** Data Grid "src" (id, name, amount, day) -> Delta Table Output "out" */
  private static TransMeta outputTrans( DeltaTableOutputMeta meta ) {
    DataGridMeta grid = new DataGridMeta();
    grid.allocate( 4 );
    grid.setFieldName( new String[] { "id", "name", "amount", "day" } );
    grid.setFieldType( new String[] { "Integer", "String", "Number", "Date" } );
    grid.setFieldFormat( new String[] { "", "", "", "yyyy-MM-dd" } );
    grid.setCurrency( new String[ 4 ] );
    grid.setDecimal( new String[ 4 ] );
    grid.setGroup( new String[ 4 ] );
    grid.setFieldLength( new int[] { -1, -1, -1, -1 } );
    grid.setFieldPrecision( new int[] { -1, -1, -1, -1 } );
    grid.setEmptyString( new boolean[ 4 ] );
    grid.setDataLines( new ArrayList<>() );
    TransMeta transMeta = new TransMeta();
    transMeta.setName( "out" );
    StepMeta src = new StepMeta( "DataGrid", "src", grid );
    StepMeta out = new StepMeta( DeltaTableOutputMeta.STEP_ID, "out", meta );
    transMeta.addStep( src );
    transMeta.addStep( out );
    transMeta.addTransHop( new TransHopMeta( src, out ) );
    return transMeta;
  }

  private static DeltaTableOutputMeta outputMeta( String tag, String target, String mode ) {
    DeltaTableOutputMeta meta = new DeltaTableOutputMeta();
    meta.setDefault();
    meta.set( tag, target );
    meta.set( DeltaTableOutputMeta.MODE, mode );
    return meta;
  }

  private void write( DeltaTableOutputMeta meta, Dataset<Row> rows ) {
    TransMeta transMeta = outputTrans( meta );
    Transformation transformation = TransMetaConverter.convert( transMeta );
    when( subscriber.getDatasetInput() ).thenReturn( java.util.Optional.of( rows ) );
    new DeltaTableOutputSparkOperation( operation( transformation, "out" ), transformation, transMeta.findStep( "out" ),
      javaSparkContext, executionContext ).write( rows );
  }

  private static DeltaTableInputMeta inputMeta( String tag, String source ) {
    DeltaTableInputMeta meta = new DeltaTableInputMeta();
    meta.setDefault();
    meta.set( tag, source );
    LakehouseField day = new LakehouseField( "order_day", "day", "Date" );
    day.setFormat( "yyyy-MM-dd" );
    meta.setFields( Arrays.asList( new LakehouseField( "id", null, "Integer" ),
      new LakehouseField( "amount", null, "Number" ), day ) );
    return meta;
  }

  private List<List<Object>> read( DeltaTableInputMeta meta ) throws Exception {
    TransMeta transMeta = new TransMeta();
    transMeta.setName( "in" );
    StepMeta in = new StepMeta( DeltaTableInputMeta.STEP_ID, "in", meta );
    StepMeta out = new StepMeta( "Dummy", "next", new DummyTransMeta() );
    transMeta.addStep( in );
    transMeta.addStep( out );
    transMeta.addTransHop( new TransHopMeta( in, out ) );
    Transformation transformation = TransMetaConverter.convert( transMeta );
    org.mockito.Mockito.clearInvocations( subscriber );
    new DeltaTableInputSparkOperation( operation( transformation, "in" ), transformation, in, javaSparkContext,
      executionContext ).apply( subscriber );
    @SuppressWarnings( "unchecked" )
    ArgumentCaptor<CompletableFuture<Dataset<Row>>> captor = ArgumentCaptor.forClass( CompletableFuture.class );
    verify( subscriber ).setDatasetOutput( captor.capture() );
    Dataset<Row> ds = captor.getValue().get();
    assertEquals( Arrays.asList( "id", "amount", "order_day" ), Arrays.asList( ds.columns() ) );
    return ds.orderBy( "id" ).collectAsList().stream()
      .map( r -> IntStream.range( 0, r.size() ).mapToObj( r::get ).collect( Collectors.toList() ) )
      .collect( Collectors.toList() );
  }

  private static List<Object> row( long id ) {
    return Arrays.asList( id, id * 1.5, day( (int) ( 1 + id % 3 ) ) );
  }

  private static List<List<Object>> expected( long... ids ) {
    return Arrays.stream( ids ).mapToObj( DeltaTableSparkOperationTest::row ).collect( Collectors.toList() );
  }

  private static Operation operation( Transformation transformation, String id ) {
    return transformation.getOperations().stream().filter( o -> o.getId().equals( id ) ).findFirst().orElseThrow();
  }

  private String path( String name ) {
    return new File( tmp.getRoot(), name ).getAbsolutePath();
  }

  // ---------- tests ----------

  @Test
  public void appendThenReadByPathAndAnOlderVersion() throws Exception {
    String path = path( "orders" );
    write( outputMeta( DeltaTableOutputMeta.PATH, path, "append" ), rows( 0, 3 ) );
    write( outputMeta( DeltaTableOutputMeta.PATH, path, "append" ), rows( 3, 5 ) );

    assertEquals( expected( 0, 1, 2, 3, 4 ), read( inputMeta( DeltaTableInputMeta.PATH, path ) ) );
    DeltaTableInputMeta v0 = inputMeta( DeltaTableInputMeta.PATH, path );
    v0.set( DeltaTableInputMeta.VERSION, "0" );
    assertEquals( expected( 0, 1, 2 ), read( v0 ) );
  }

  @Test
  public void overwriteReplacesTheTable() throws Exception {
    String path = path( "orders" );
    write( outputMeta( DeltaTableOutputMeta.PATH, path, "append" ), rows( 0, 5 ) );
    write( outputMeta( DeltaTableOutputMeta.PATH, path, "overwrite" ), rows( 7, 9 ) );
    assertEquals( expected( 7, 8 ), read( inputMeta( DeltaTableInputMeta.PATH, path ) ) );
  }

  @Test
  public void replaceWhereOverwritesOnlyMatchingRows() throws Exception {
    String path = path( "orders" );
    write( outputMeta( DeltaTableOutputMeta.PATH, path, "append" ), rows( 0, 6 ) );
    DeltaTableOutputMeta replace = outputMeta( DeltaTableOutputMeta.PATH, path, "replace_where" );
    replace.set( DeltaTableOutputMeta.CONDITION, "id >= 4" );
    write( replace, rows( 4, 5 ) );
    assertEquals( expected( 0, 1, 2, 3, 4 ), read( inputMeta( DeltaTableInputMeta.PATH, path ) ) );

    // a written row outside the condition is refused, and the table is unchanged
    try {
      write( replace, rows( 1, 2 ) );
      fail( "a row outside the replaceWhere condition must fail the write" );
    } catch ( Exception expectedFailure ) {
      assertEquals( expected( 0, 1, 2, 3, 4 ), read( inputMeta( DeltaTableInputMeta.PATH, path ) ) );
    }
  }

  @Test
  public void newColumnsNeedMergeSchema() throws Exception {
    String path = path( "orders" );
    write( outputMeta( DeltaTableOutputMeta.PATH, path, "append" ), rows( 0, 2 ).drop( "name" ) );
    try {
      write( outputMeta( DeltaTableOutputMeta.PATH, path, "append" ), rows( 2, 3 ) );
      fail( "an extra column without merge_schema must fail" );
    } catch ( Exception expectedFailure ) {
      assertTrue( expectedFailure.getMessage(), expectedFailure.getMessage().contains( "name" ) );
    }
    DeltaTableOutputMeta merge = outputMeta( DeltaTableOutputMeta.PATH, path, "append" );
    merge.set( DeltaTableOutputMeta.MERGE_SCHEMA, "Y" );
    write( merge, rows( 2, 3 ) );
    assertTrue( Arrays.asList( DeltaTable.forPath( sparkSession, path ).toDF().columns() ).contains( "name" ) );
    assertEquals( expected( 0, 1, 2 ), read( inputMeta( DeltaTableInputMeta.PATH, path ) ) );
  }

  @Test
  public void tableByNameWithFilterAndTimeTravel() throws Exception {
    write( outputMeta( DeltaTableOutputMeta.TABLE, "default.orders_by_name", "append" ), rows( 0, 4 ) );
    write( outputMeta( DeltaTableOutputMeta.TABLE, "default.orders_by_name", "append" ), rows( 4, 6 ) );
    DeltaTableInputMeta filtered = inputMeta( DeltaTableInputMeta.TABLE, "default.orders_by_name" );
    filtered.set( DeltaTableInputMeta.FILTER, "id % 2 = 0" );
    assertEquals( expected( 0, 2, 4 ), read( filtered ) );
    filtered.set( DeltaTableInputMeta.VERSION, "0" );
    assertEquals( expected( 0, 2 ), read( filtered ) );
    sparkSession.sql( "DROP TABLE default.orders_by_name" );
  }

  @Test
  public void fieldsAreCastToTheTypesOfAnExistingTable() throws Exception {
    String path = path( "narrow" );
    sparkSession.sql( "CREATE TABLE delta.`" + path + "` (id INT, name STRING, amount DOUBLE, day TIMESTAMP) "
      + "USING delta" );
    write( outputMeta( DeltaTableOutputMeta.PATH, path, "append" ), rows( 0, 3 ) );
    assertEquals( DataTypes.IntegerType, DeltaTable.forPath( sparkSession, path ).toDF().schema().apply( "id" )
      .dataType() );
    assertEquals( expected( 0, 1, 2 ), read( inputMeta( DeltaTableInputMeta.PATH, path ) ) );

    // a long that does not fit the int column fails instead of wrapping around
    Dataset<Row> big = sparkSession.createDataFrame(
      Collections.singletonList( RowFactory.create( 5_000_000_000L, "big", 1.0, day( 1 ) ) ), ROWS );
    try {
      write( outputMeta( DeltaTableOutputMeta.PATH, path, "append" ), big );
      fail( "an overflowing value must fail the write" );
    } catch ( Exception expectedFailure ) {
      assertEquals( expected( 0, 1, 2 ), read( inputMeta( DeltaTableInputMeta.PATH, path ) ) );
    }
  }

  @Test
  public void partitionColumns() throws Exception {
    String path = path( "partitioned" );
    DeltaTableOutputMeta meta = outputMeta( DeltaTableOutputMeta.PATH, path, "overwrite" );
    meta.set( DeltaTableOutputMeta.PARTITION_COLUMNS, " day , name" );
    write( meta, rows( 0, 3 ) );
    List<Row> detail = DeltaTable.forPath( sparkSession, path ).detail().select( "partitionColumns" ).collectAsList();
    assertEquals( Arrays.asList( "day", "name" ), detail.get( 0 ).getList( 0 ) );
  }

  @Test
  public void applyWritesThroughTheDriverActionAndCountsRows() throws Exception {
    String path = path( "applied" );
    TransMeta transMeta = outputTrans( outputMeta( DeltaTableOutputMeta.PATH, path, "append" ) );
    Transformation transformation = TransMetaConverter.convert( transMeta );
    when( subscriber.getDatasetInput() ).thenReturn( java.util.Optional.of( rows( 0, 4 ) ) );
    new DeltaTableOutputSparkOperation( operation( transformation, "out" ), transformation,
      transMeta.findStep( "out" ), javaSparkContext, executionContext ).apply( subscriber );
    assertEquals( 4, DeltaTable.forPath( sparkSession, path ).toDF().count() );
    assertEquals( 4L, subscriber.getMetricsAccumulator().getRowOut() );
  }

  @Test
  public void inputNeedsTableOrPath() {
    DeltaTableInputMeta meta = inputMeta( DeltaTableInputMeta.PATH, path( "x" ) );
    meta.set( DeltaTableInputMeta.TABLE, "default.x" );
    try {
      read( meta );
      fail();
    } catch ( Exception e ) {
      assertNotNull( e.getMessage() );
      assertTrue( e.getMessage(), e.getMessage().contains( "set either a table name or a path" ) );
    }
  }

  @Test
  public void quotedColumnNames() {
    assertEquals( "`a.b`", DeltaTableInputSparkOperation.quote( "a.b" ) );
    assertEquals( "`we``ird`", DeltaTableInputSparkOperation.quote( "we`ird" ) );
  }
}
