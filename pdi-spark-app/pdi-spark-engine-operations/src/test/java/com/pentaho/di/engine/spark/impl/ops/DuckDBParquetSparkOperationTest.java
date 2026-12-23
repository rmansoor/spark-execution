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

import com.crosswalkdata.di.trans.steps.parquet.input.DuckDBParquetInputField;
import com.crosswalkdata.di.trans.steps.parquet.input.DuckDBParquetInputMeta;
import com.crosswalkdata.di.trans.steps.parquet.output.DuckDBParquetOutputField;
import com.crosswalkdata.di.trans.steps.parquet.output.DuckDBParquetOutputMeta;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SaveMode;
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
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.Trans;
import org.pentaho.di.trans.TransHopMeta;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.RowAdapter;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.step.StepMetaInterface;
import org.pentaho.di.trans.steps.datagrid.DataGridMeta;
import org.pentaho.di.trans.steps.dummytrans.DummyTransMeta;

import java.io.File;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.sql.Date;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The DuckDB Parquet steps (parquet-plugin) on both engines: the Kettle engine runs them with DuckDB, the Spark engine
 * with the native operations, on the same files. The rows must be the same.
 */
public class DuckDBParquetSparkOperationTest extends BaseSparkTest {

  @ClassRule public static TemporaryFolder warehouse = new TemporaryFolder();
  @Rule public TemporaryFolder tmp = new TemporaryFolder();
  private static final String[] PROPS = { "spark.sql.extensions", "spark.sql.catalog.spark_catalog" };

  @BeforeClass
  public static void deltaSession() {
    System.setProperty( PROPS[ 0 ], "io.delta.sql.DeltaSparkSessionExtension" );
    System.setProperty( PROPS[ 1 ], "org.apache.spark.sql.delta.catalog.DeltaCatalog" );
  }

  @AfterClass
  public static void plainSession() {
    Arrays.stream( PROPS ).forEach( System::clearProperty );
  }

  @Before
  public void registerSteps() throws Exception {
    register( "DuckDBParquetInput", DuckDBParquetInputMeta.class );
    register( "DuckDBParquetOutput", DuckDBParquetOutputMeta.class );
    when( pluginRegistry.getOperationFactoryByStepId( "DuckDBParquetInput" ) )
      .thenReturn( DuckDBParquetInputSparkOperation.factory() );
    when( pluginRegistry.getOperationFactoryByStepId( "DuckDBParquetOutput" ) )
      .thenReturn( DuckDBParquetOutputSparkOperation.factory() );
    doAnswer( runRunnable() ).when( subscriber ).registerDriverAction( any( Runnable.class ) );
    when( subscriber.getExpectedOutputs() ).thenReturn( Collections.emptySet() );
  }

  private static void register( String id, Class<?> metaClass ) throws Exception {
    PluginRegistry registry = PluginRegistry.getInstance();
    if ( registry.findPluginWithId( StepPluginType.class, id ) != null ) {
      return;
    }
    registry.registerPlugin( StepPluginType.class, new org.pentaho.di.core.plugins.Plugin( new String[] { id },
      StepPluginType.class, StepMetaInterface.class, "Input", id, id, null, false, false,
      Map.of( StepMetaInterface.class, metaClass.getName() ), new ArrayList<>(), null, null ) );
  }

  // ---------- data ----------

  private static final StructType SALES = new StructType()
    .add( "id", DataTypes.LongType ).add( "name", DataTypes.StringType ).add( "amount", DataTypes.DoubleType )
    .add( "day", DataTypes.DateType ).add( "ts", DataTypes.TimestampType );

  /** Test files as the DuckDB step writes them: timestamps UTC-adjusted (Spark's default INT96 has no UTC flag). */
  @Before
  public void utcAdjustedTimestamps() {
    sparkSession.conf().set( "spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS" );
  }

  private Dataset<Row> sales( int from, int to ) {
    List<Row> rows = IntStream.range( from, to ).mapToObj( i -> RowFactory.create( (long) i, i % 7 == 0 ? null : "n" + i,
      i * 1.25, Date.valueOf( "2026-12-0" + ( 1 + i % 9 ) ), Timestamp.valueOf( "2026-12-01 10:00:00" ).getTime() + i
        * 60_000L ) )
      .map( r -> RowFactory.create( r.get( 0 ), r.get( 1 ), r.get( 2 ), r.get( 3 ), new Timestamp( r.getLong( 4 ) ) ) )
      .collect( Collectors.toList() );
    return sparkSession.createDataFrame( rows, SALES );
  }

  /** sales/ with part files, a subfolder with more part files, and a text file that must be ignored */
  private File salesFolder() throws Exception {
    File dir = new File( tmp.getRoot(), "sales" );
    sales( 0, 40 ).repartition( 3 ).write().parquet( dir.getAbsolutePath() );
    sales( 40, 55 ).repartition( 2 ).write().parquet( new File( dir, "more" ).getAbsolutePath() );
    Files.writeString( new File( dir, "notes.txt" ).toPath(), "not parquet" );
    return dir;
  }

  private static DuckDBParquetInputField field( String column, String name, int type ) {
    return new DuckDBParquetInputField( column, name, type );
  }

  private static DuckDBParquetInputMeta inputMeta( String... files ) {
    DuckDBParquetInputMeta meta = new DuckDBParquetInputMeta();
    meta.setDefault();
    meta.setFileNames( files );
    meta.setFields( new DuckDBParquetInputField[] {
      field( "id", "id", ValueMetaInterface.TYPE_INTEGER ),
      field( "name", "customer", ValueMetaInterface.TYPE_STRING ),
      field( "amount", "amount", ValueMetaInterface.TYPE_NUMBER ),
      field( "day", "day", ValueMetaInterface.TYPE_DATE ),
      field( "ts", "ts", ValueMetaInterface.TYPE_TIMESTAMP ) } );
    return meta;
  }

  // ---------- running ----------

  private static TransMeta inputTrans( DuckDBParquetInputMeta meta ) {
    TransMeta transMeta = new TransMeta();
    transMeta.setName( "in" );
    StepMeta in = new StepMeta( "DuckDBParquetInput", "in", meta );
    StepMeta out = new StepMeta( "Dummy", "out", new DummyTransMeta() );
    transMeta.addStep( in );
    transMeta.addStep( out );
    transMeta.addTransHop( new TransHopMeta( in, out ) );
    return transMeta;
  }

  private static List<List<Object>> onKettle( TransMeta transMeta ) throws Exception {
    Trans trans = new Trans( transMeta );
    trans.prepareExecution( null );
    List<List<Object>> rows = Collections.synchronizedList( new ArrayList<>() );
    trans.findRunThread( "out" ).addRowListener( new RowAdapter() {
      @Override public void rowWrittenEvent( RowMetaInterface rowMeta, Object[] row ) {
        rows.add( normalise( Arrays.asList( Arrays.copyOf( row, rowMeta.size() ) ) ) );
      }
    } );
    trans.startThreads();
    trans.waitUntilFinished();
    assertEquals( "errors on the Kettle engine", 0, trans.getErrors() );
    return sorted( rows );
  }

  private List<List<Object>> onSpark( TransMeta transMeta ) throws Exception {
    StepMeta step = transMeta.findStep( "in" );
    assertTrue( DuckDBParquetInputSparkOperation.isSupported( step ) );
    Transformation transformation = TransMetaConverter.convert( transMeta );
    clearInvocations( subscriber );
    new DuckDBParquetInputSparkOperation( operation( transformation, "in" ), transformation, step, javaSparkContext,
      executionContext ).apply( subscriber );
    @SuppressWarnings( "unchecked" )
    ArgumentCaptor<CompletableFuture<Dataset<Row>>> captor = ArgumentCaptor.forClass( CompletableFuture.class );
    verify( subscriber ).setDatasetOutput( captor.capture() );
    return sorted( captor.getValue().get().collectAsList().stream()
      .map( r -> normalise( IntStream.range( 0, r.size() ).mapToObj( r::get ).collect( Collectors.toList() ) ) )
      .collect( Collectors.toList() ) );
  }

  /** Kettle gives java.util.Date for Date fields and Spark a Timestamp; compare them as instants. */
  private static List<Object> normalise( List<Object> row ) {
    return row.stream().map( v -> v instanceof java.util.Date ? (Object) ( (java.util.Date) v ).getTime() : v )
      .collect( Collectors.toList() );
  }

  private static List<List<Object>> sorted( List<List<Object>> rows ) {
    List<List<Object>> copy = new ArrayList<>( rows );
    copy.sort( Comparator.comparing( r -> String.valueOf( r ) ) );
    return copy;
  }

  private static Operation operation( Transformation transformation, String id ) {
    return transformation.getOperations().stream().filter( o -> o.getId().equals( id ) ).findFirst().orElseThrow();
  }

  private void assertSameOnBothEngines( DuckDBParquetInputMeta meta, int expectedRows ) throws Exception {
    List<List<Object>> kettle = onKettle( inputTrans( meta ) );
    List<List<Object>> spark = onSpark( inputTrans( meta ) );
    assertEquals( expectedRows, kettle.size() );
    assertEquals( kettle, spark );
  }

  // ---------- input ----------

  @Test
  public void folderWithSubfoldersAndTheFileName() throws Exception {
    DuckDBParquetInputMeta meta = inputMeta( salesFolder().getAbsolutePath() );
    meta.setIncludeFilename( true );
    meta.setFilenameField( "source_file" );
    assertSameOnBothEngines( meta, 55 );
  }

  @Test
  public void filesWithDifferentColumnsAreCombinedByName() throws Exception {
    File a = new File( tmp.getRoot(), "a" );
    File b = new File( tmp.getRoot(), "b" );
    sales( 0, 5 ).drop( "amount" ).write().parquet( a.getAbsolutePath() );
    sales( 5, 9 ).drop( "name" ).write().parquet( b.getAbsolutePath() );
    assertSameOnBothEngines( inputMeta( a.getAbsolutePath(), b.getAbsolutePath() ), 9 );
  }

  @Test
  public void hivePartitionFoldersBecomeColumns() throws Exception {
    File dir = new File( tmp.getRoot(), "by_year" );
    sales( 0, 6 ).withColumn( "year", org.apache.spark.sql.functions.lit( 2025 ) ).write().partitionBy( "year" )
      .parquet( dir.getAbsolutePath() );
    sales( 6, 10 ).withColumn( "year", org.apache.spark.sql.functions.lit( 2026 ) ).write().mode( SaveMode.Append )
      .partitionBy( "year" ).parquet( dir.getAbsolutePath() );
    DuckDBParquetInputMeta meta = inputMeta( dir.getAbsolutePath() );
    meta.setHivePartitioning( true );
    DuckDBParquetInputField[] fields = Arrays.copyOf( meta.getFields(), 6 );
    fields[ 5 ] = field( "year", "year", ValueMetaInterface.TYPE_INTEGER );
    meta.setFields( fields );
    assertSameOnBothEngines( meta, 10 );
  }

  @Test
  public void wildcards() throws Exception {
    File dir = salesFolder();
    assertSameOnBothEngines( inputMeta( dir.getAbsolutePath() + "/part-*.parquet" ), 40 );
  }

  @Test
  public void rowLimit() throws Exception {
    DuckDBParquetInputMeta meta = inputMeta( salesFolder().getAbsolutePath() );
    meta.setRowLimit( "7" );
    assertEquals( 7, onKettle( inputTrans( meta ) ).size() );
    assertEquals( 7, onSpark( inputTrans( meta ) ).size() );
  }

  @Test
  public void missingFiles() throws Exception {
    File empty = tmp.newFolder( "empty" );
    DuckDBParquetInputMeta allowed = inputMeta( new File( tmp.getRoot(), "nothing-here" ).getAbsolutePath(),
      empty.getAbsolutePath() );
    allowed.setAllowMissingFiles( true );
    assertSameOnBothEngines( allowed, 0 );

    DuckDBParquetInputMeta required = inputMeta( new File( tmp.getRoot(), "nothing-here" ).getAbsolutePath() );
    try {
      onSpark( inputTrans( required ) );
      fail( "a missing input must fail when missing files are not allowed" );
    } catch ( Exception e ) {
      assertTrue( e.getMessage(), e.getMessage().contains( "no Parquet files found" ) );
    }
  }

  @Test
  public void deltaTablesReadTheLatestVersion() throws Exception {
    String table = new File( tmp.getRoot(), "delta_sales" ).getAbsolutePath();
    sales( 0, 5 ).write().format( "delta" ).save( table );
    sales( 5, 8 ).write().format( "delta" ).mode( SaveMode.Append ).save( table );
    DuckDBParquetInputMeta meta = inputMeta( table );
    meta.setTableFormat( "DELTA" );
    List<List<Object>> spark = onSpark( inputTrans( meta ) );
    assertEquals( 8, spark.size() );
    assertEquals( Arrays.asList( 0L, null, 0.0 ), spark.get( 0 ).subList( 0, 3 ) );
  }

  @Test
  public void icebergRunsAsAGenericStep() {
    DuckDBParquetInputMeta meta = inputMeta( "/tables/iceberg" );
    meta.setTableFormat( "ICEBERG" );
    assertFalse( DuckDBParquetInputSparkOperation.isSupported( inputTrans( meta ).findStep( "in" ) ) );
  }

  // ---------- output ----------

  /** Data Grid "src" (id Integer, name String, amount Number, day Date) -> DuckDB Parquet Output "out" */
  private static TransMeta outputTrans( DuckDBParquetOutputMeta meta ) {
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
    StepMeta out = new StepMeta( "DuckDBParquetOutput", "out", meta );
    transMeta.addStep( src );
    transMeta.addStep( out );
    transMeta.addTransHop( new TransHopMeta( src, out ) );
    return transMeta;
  }

  private static final StructType GRID = new StructType().add( "id", DataTypes.LongType )
    .add( "name", DataTypes.StringType ).add( "amount", DataTypes.DoubleType ).add( "day", DataTypes.TimestampType );

  private Dataset<Row> gridRows( int n ) {
    return sparkSession.createDataFrame( IntStream.range( 0, n ).mapToObj( i -> RowFactory.create( (long) i, "n" + i,
      i * 2.5, Timestamp.valueOf( "2026-12-0" + ( 1 + i % 9 ) + " 00:00:00" ) ) ).collect( Collectors.toList() ), GRID );
  }

  private DuckDBParquetOutputMeta outputMeta( String filename ) {
    DuckDBParquetOutputMeta meta = new DuckDBParquetOutputMeta();
    meta.setDefault();
    meta.setFilename( filename );
    return meta;
  }

  private void write( DuckDBParquetOutputMeta meta, Dataset<Row> rows ) {
    TransMeta transMeta = outputTrans( meta );
    Transformation transformation = TransMetaConverter.convert( transMeta );
    new DuckDBParquetOutputSparkOperation( operation( transformation, "out" ), transformation,
      transMeta.findStep( "out" ), javaSparkContext, executionContext ).write( rows );
  }

  @Test
  public void outputFolderIsReadBackByTheDuckDBStepOnTheKettleEngine() throws Exception {
    String base = new File( tmp.getRoot(), "out/orders" ).getAbsolutePath();
    DuckDBParquetOutputMeta meta = outputMeta( base );
    meta.setFields( new DuckDBParquetOutputField[] {
      new DuckDBParquetOutputField( "id", "order_id", "INTEGER" ),
      new DuckDBParquetOutputField( "amount", null, "DECIMAL" ),
      new DuckDBParquetOutputField( "day", null, "DATE" ),
      new DuckDBParquetOutputField( "name", "customer", null ) } );
    meta.getFields()[ 1 ].setPrecision( "10" );
    meta.getFields()[ 1 ].setScale( "2" );
    meta.setCompression( "ZSTD" );
    write( meta, gridRows( 12 ) );

    String written = base + ".parquet";
    StructType schema = sparkSession.read().parquet( written ).schema();
    assertEquals( DataTypes.IntegerType, schema.apply( "order_id" ).dataType() );
    assertEquals( DataTypes.createDecimalType( 10, 2 ), schema.apply( "amount" ).dataType() );
    assertEquals( DataTypes.DateType, schema.apply( "day" ).dataType() );
    assertEquals( DataTypes.StringType, schema.apply( "customer" ).dataType() );

    DuckDBParquetInputMeta back = new DuckDBParquetInputMeta();
    back.setDefault();
    back.setFileNames( new String[] { written } );
    back.setFields( new DuckDBParquetInputField[] {
      field( "order_id", "order_id", ValueMetaInterface.TYPE_INTEGER ),
      field( "amount", "amount", ValueMetaInterface.TYPE_BIGNUMBER ),
      field( "customer", "customer", ValueMetaInterface.TYPE_STRING ) } );
    List<List<Object>> rows = onKettle( inputTrans( back ) );
    assertEquals( 12, rows.size() );
    assertTrue( rows.contains( Arrays.asList( 3L, new BigDecimal( "7.50" ), "n3" ) ) );
  }

  @Test
  public void timestampsWrittenOnSparkKeepTheirInstantOnTheKettleEngine() throws Exception {
    // the session default (INT96) must not leak into the step's files
    sparkSession.conf().unset( "spark.sql.parquet.outputTimestampType" );
    String base = new File( tmp.getRoot(), "stamps" ).getAbsolutePath();
    write( outputMeta( base ), gridRows( 4 ) );
    DuckDBParquetInputMeta back = new DuckDBParquetInputMeta();
    back.setDefault();
    back.setFileNames( new String[] { base + ".parquet" } );
    back.setFields( new DuckDBParquetInputField[] { field( "id", "id", ValueMetaInterface.TYPE_INTEGER ),
      field( "day", "day", ValueMetaInterface.TYPE_TIMESTAMP ) } );
    List<List<Object>> rows = onKettle( inputTrans( back ) );
    assertTrue( rows.toString(), rows.contains( Arrays.asList( 2L,
      Timestamp.valueOf( "2026-12-03 00:00:00" ).getTime() ) ) );
    assertFalse( sparkSession.conf().contains( "spark.sql.parquet.outputTimestampType" ) );
  }

  @Test
  public void everyFieldWithDefaultTypesAndTheOverwriteSetting() throws Exception {
    String base = new File( tmp.getRoot(), "all" ).getAbsolutePath();
    write( outputMeta( base ), gridRows( 3 ) );
    StructType schema = sparkSession.read().parquet( base + ".parquet" ).schema();
    assertEquals( Arrays.asList( "id", "name", "amount", "day" ), Arrays.asList( schema.fieldNames() ) );
    assertEquals( DataTypes.LongType, schema.apply( "id" ).dataType() );
    assertEquals( DataTypes.TimestampType, schema.apply( "day" ).dataType() );

    try {
      write( outputMeta( base ), gridRows( 5 ) );
      fail( "an existing output without overwrite must fail" );
    } catch ( Exception e ) {
      assertTrue( e.getMessage(), e.getMessage().contains( "already exists and overwriting is not enabled" ) );
    }
    DuckDBParquetOutputMeta overwrite = outputMeta( base );
    overwrite.setOverwrite( true );
    write( overwrite, gridRows( 5 ) );
    assertEquals( 5, sparkSession.read().parquet( base + ".parquet" ).count() );
  }

  @Test
  public void fileNameAsTheDuckDBStepBuildsIt() throws Exception {
    DuckDBParquetOutputMeta meta = outputMeta( "/data/sales" );
    meta.setIncludeDate( true );
    meta.setIncludeTime( true );
    java.util.Date now = new java.text.SimpleDateFormat( "yyyy-MM-dd HH:mm:ss" ).parse( "2026-12-23 14:05:09" );
    StepMeta step = outputTrans( meta ).findStep( "out" );
    assertEquals( meta.buildFilename( step.getParentTransMeta(), now ),
      DuckDBParquetOutputSparkOperation.filename( new StepSettings( step ), now ) );
    meta.setSpecifyDateFormat( true );
    meta.setDateFormat( "yyyy-MM" );
    meta.setExtension( "pq" );
    step = outputTrans( meta ).findStep( "out" );
    assertEquals( "/data/sales_2026-12.pq", DuckDBParquetOutputSparkOperation.filename( new StepSettings( step ), now ) );
    assertEquals( meta.buildFilename( step.getParentTransMeta(), now ),
      DuckDBParquetOutputSparkOperation.filename( new StepSettings( step ), now ) );
  }

  @Test
  public void compressionNames() {
    assertEquals( "snappy", DuckDBParquetOutputSparkOperation.compression( null ) );
    assertEquals( "lz4_raw", DuckDBParquetOutputSparkOperation.compression( "LZ4_RAW" ) );
    assertEquals( "uncompressed", DuckDBParquetOutputSparkOperation.compression( "uncompressed" ) );
  }
}
