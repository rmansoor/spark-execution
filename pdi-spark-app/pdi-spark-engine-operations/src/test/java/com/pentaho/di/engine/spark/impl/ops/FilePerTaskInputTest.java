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

import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.apache.spark.sql.Dataset;
import org.junit.Before;
import org.junit.BeforeClass;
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
import org.pentaho.di.trans.steps.dummytrans.DummyTransMeta;
import org.pentaho.di.trans.steps.excelinput.ExcelInputField;
import org.pentaho.di.trans.steps.excelinput.ExcelInputMeta;
import org.pentaho.di.trans.steps.excelinput.SpreadSheetType;
import org.pentaho.di.trans.steps.jsoninput.JsonInputField;
import org.pentaho.di.trans.steps.jsoninput.JsonInputMeta;

import java.io.File;
import java.io.FileOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * CWDI-282: JSON input and Excel input read their files in parallel, one file per Spark task, with the unchanged
 * Kettle step, and give the same rows as the Kettle engine.
 */
@SuppressWarnings( "unchecked" )
public class FilePerTaskInputTest extends BaseSparkTest {

  @Rule public TemporaryFolder tmp = new TemporaryFolder();

  @BeforeClass
  public static void registerPlugins() throws Exception {
    register( "JsonInput", "JSON input", JsonInputMeta.class );
    register( "ExcelInput", "Microsoft Excel input", ExcelInputMeta.class );
  }

  private static void register( String id, String name, Class<?> metaClass ) throws Exception {
    PluginRegistry registry = PluginRegistry.getInstance();
    if ( registry.findPluginWithId( StepPluginType.class, id ) != null ) {
      return;
    }
    registry.registerPlugin( StepPluginType.class, new org.pentaho.di.core.plugins.Plugin( new String[] { id },
      StepPluginType.class, StepMetaInterface.class, "Input", name, name, null, false, false,
      java.util.Map.of( StepMetaInterface.class, metaClass.getName() ), new ArrayList<>(), null, null ) );
  }

  @Before
  public void registerFactories() throws Exception {
    registerPlugins();
    when( pluginRegistry.getOperationFactoryByStepId( "JsonInput" ) ).thenReturn( JsonInputSparkOperation.factory() );
    when( pluginRegistry.getOperationFactoryByStepId( "ExcelInput" ) ).thenReturn( ExcelInputSparkOperation.factory() );
  }

  // ---------- helpers ----------

  private static TransMeta trans( String stepId, String stepName, StepMetaInterface meta ) {
    TransMeta transMeta = new TransMeta();
    transMeta.setName( "t" );
    StepMeta source = new StepMeta( stepId, stepName, meta );
    StepMeta out = new StepMeta( "Dummy", "out", new DummyTransMeta() );
    transMeta.addStep( source );
    transMeta.addStep( out );
    transMeta.addTransHop( new TransHopMeta( source, out ) );
    return transMeta;
  }

  private static List<List<Object>> runOnKettle( TransMeta transMeta ) throws Exception {
    Trans trans = new Trans( transMeta );
    trans.prepareExecution( null );
    List<List<Object>> rows = Collections.synchronizedList( new ArrayList<>() );
    trans.findRunThread( "out" ).addRowListener( new RowAdapter() {
      @Override public void rowWrittenEvent( RowMetaInterface rowMeta, Object[] row ) {
        rows.add( new ArrayList<>( Arrays.asList( Arrays.copyOf( row, rowMeta.size() ) ) ) );
      }
    } );
    trans.startThreads();
    trans.waitUntilFinished();
    assertEquals( 0, trans.getErrors() );
    return rows;
  }

  private Dataset<org.apache.spark.sql.Row> runOnSpark( FilePerTaskInputSparkOperation op ) throws Exception {
    op.apply( subscriber );
    ArgumentCaptor<CompletableFuture<Dataset<org.apache.spark.sql.Row>>> captor =
      ArgumentCaptor.forClass( CompletableFuture.class );
    verify( subscriber ).setDatasetOutput( captor.capture() );
    return captor.getValue().get();
  }

  private static List<List<Object>> values( Dataset<org.apache.spark.sql.Row> dataset ) {
    return dataset.collectAsList().stream()
      .map( r -> IntStream.range( 0, r.size() ).mapToObj( r::get ).collect( Collectors.toList() ) )
      .collect( Collectors.toList() );
  }

  private static Operation operation( Transformation transformation, String id ) {
    return transformation.getOperations().stream().filter( o -> o.getId().equals( id ) ).findFirst().orElseThrow();
  }

  // ---------- JSON input ----------

  private File jsonFolder( int files, int rowsPerFile ) throws Exception {
    File dir = tmp.newFolder( "json" );
    for ( int f = 0; f < files; f++ ) {
      StringBuilder sb = new StringBuilder( "[" );
      for ( int r = 0; r < rowsPerFile; r++ ) {
        int id = f * rowsPerFile + r;
        sb.append( r == 0 ? "" : "," ).append( "{\"id\":" ).append( id ).append( ",\"name\":\"n" ).append( id )
          .append( "\",\"amount\":" ).append( id * 0.5 ).append( '}' );
      }
      Files.writeString( new File( dir, String.format( "part-%02d.json", f ) ).toPath(), sb.append( ']' ).toString(),
        StandardCharsets.UTF_8 );
    }
    Files.writeString( new File( dir, "notes.txt" ).toPath(), "not json" );
    return dir;
  }

  private static JsonInputField jsonField( String name, String path, int type ) {
    JsonInputField f = new JsonInputField( name );
    f.setPath( path );
    f.setType( type );
    return f;
  }

  private static JsonInputMeta jsonMeta( File dir ) {
    JsonInputMeta meta = new JsonInputMeta();
    meta.setDefault();
    meta.allocate( 1, 3 );
    meta.setFileName( new String[] { dir.getAbsolutePath() } );
    meta.setFileMask( new String[] { ".*\\.json" } );
    meta.setExcludeFileMask( new String[] { "" } );
    meta.setFileRequired( new String[] { "Y" } );
    meta.setIncludeSubFolders( new String[] { "N" } );
    meta.setInputFields( new JsonInputField[] {
      jsonField( "id", "$.[*].id", ValueMetaInterface.TYPE_INTEGER ),
      jsonField( "name", "$.[*].name", ValueMetaInterface.TYPE_STRING ),
      jsonField( "amount", "$.[*].amount", ValueMetaInterface.TYPE_NUMBER ) } );
    return meta;
  }

  @Test
  public void jsonInputMatchesTheKettleEngine() throws Exception {
    TransMeta transMeta = trans( "JsonInput", "json", jsonMeta( jsonFolder( 4, 25 ) ) );
    List<List<Object>> expected = runOnKettle( transMeta );
    StepMeta step = transMeta.findStep( "json" );
    assertTrue( JsonInputSparkOperation.isSupported( step ) );

    Transformation transformation = TransMetaConverter.convert( transMeta );
    JsonInputSparkOperation op = new JsonInputSparkOperation( operation( transformation, "json" ), transformation, step,
      javaSparkContext, executionContext );
    assertEquals( 4, op.files().size() );
    Dataset<org.apache.spark.sql.Row> out = runOnSpark( op );

    assertEquals( 100, expected.size() );
    assertEquals( 4, out.rdd().getNumPartitions() );
    assertEquals( expected, values( out ) );
  }

  @Test
  public void jsonOptionsThatSpanFilesFallBackToTheGenericStep() throws Exception {
    File dir = jsonFolder( 1, 1 );
    JsonInputMeta limit = jsonMeta( dir );
    limit.setRowLimit( 10 );
    assertFalse( JsonInputSparkOperation.isSupported( trans( "JsonInput", "j", limit ).findStep( "j" ) ) );
    JsonInputMeta rowNumber = jsonMeta( dir );
    rowNumber.setIncludeRowNumber( true );
    assertFalse( JsonInputSparkOperation.isSupported( trans( "JsonInput", "j", rowNumber ).findStep( "j" ) ) );
    JsonInputMeta inField = jsonMeta( dir );
    inField.setInFields( true );
    assertFalse( JsonInputSparkOperation.isSupported( trans( "JsonInput", "j", inField ).findStep( "j" ) ) );
    JsonInputMeta url = jsonMeta( dir );
    url.setReadUrl( true );
    assertFalse( JsonInputSparkOperation.isSupported( trans( "JsonInput", "j", url ).findStep( "j" ) ) );
  }

  @Test
  public void aMissingRequiredFolderFails() throws Exception {
    TransMeta transMeta = trans( "JsonInput", "json", jsonMeta( new File( tmp.getRoot(), "missing" ) ) );
    Transformation transformation = TransMetaConverter.convert( transMeta );
    JsonInputSparkOperation op = new JsonInputSparkOperation( operation( transformation, "json" ), transformation,
      transMeta.findStep( "json" ), javaSparkContext, executionContext );
    try {
      op.files();
      org.junit.Assert.fail( "expected a failure" );
    } catch ( RuntimeException expected ) {
      assertTrue( expected.getMessage(), expected.getMessage().contains( "required file not found" ) );
    }
  }

  // ---------- Excel input ----------

  private File excelFolder( int files, int rowsPerFile ) throws Exception {
    File dir = tmp.newFolder( "excel" );
    for ( int f = 0; f < files; f++ ) {
      try ( XSSFWorkbook wb = new XSSFWorkbook();
            FileOutputStream out = new FileOutputStream( new File( dir, String.format( "book-%02d.xlsx", f ) ) ) ) {
        Sheet sheet = wb.createSheet( "data" );
        Row header = sheet.createRow( 0 );
        header.createCell( 0 ).setCellValue( "id" );
        header.createCell( 1 ).setCellValue( "name" );
        for ( int r = 0; r < rowsPerFile; r++ ) {
          int id = f * rowsPerFile + r;
          Row row = sheet.createRow( r + 1 );
          row.createCell( 0 ).setCellValue( id );
          row.createCell( 1 ).setCellValue( "name " + id );
        }
        wb.write( out );
      }
    }
    return dir;
  }

  private static ExcelInputMeta excelMeta( File dir ) {
    ExcelInputMeta meta = new ExcelInputMeta();
    meta.setDefault();
    meta.allocate( 1, 1, 2 );
    meta.setFileName( new String[] { dir.getAbsolutePath() } );
    meta.setFileMask( new String[] { ".*\\.xlsx" } );
    meta.setExcludeFileMask( new String[] { "" } );
    meta.setFileRequired( new String[] { "Y" } );
    meta.setIncludeSubFolders( new String[] { "N" } );
    meta.setSheetName( new String[] { "data" } );
    meta.setStartRow( new int[] { 0 } );
    meta.setStartColumn( new int[] { 0 } );
    meta.setStartsWithHeader( true );
    meta.setIgnoreEmptyRows( true );
    meta.setSpreadSheetType( SpreadSheetType.POI );
    ExcelInputField id = new ExcelInputField( "id", -1, -1 );
    id.setType( ValueMetaInterface.TYPE_INTEGER );
    ExcelInputField name = new ExcelInputField( "name", -1, -1 );
    name.setType( ValueMetaInterface.TYPE_STRING );
    meta.setField( new ExcelInputField[] { id, name } );
    meta.normilizeAllocation();
    return meta;
  }

  @Test
  public void excelInputMatchesTheKettleEngine() throws Exception {
    TransMeta transMeta = trans( "ExcelInput", "excel", excelMeta( excelFolder( 3, 40 ) ) );
    List<List<Object>> expected = runOnKettle( transMeta );
    StepMeta step = transMeta.findStep( "excel" );
    assertTrue( ExcelInputSparkOperation.isSupported( step ) );

    Transformation transformation = TransMetaConverter.convert( transMeta );
    Dataset<org.apache.spark.sql.Row> out = runOnSpark( new ExcelInputSparkOperation( operation( transformation,
      "excel" ), transformation, step, javaSparkContext, executionContext ) );

    assertEquals( 120, expected.size() );
    assertEquals( 3, out.rdd().getNumPartitions() );
    assertEquals( expected, values( out ) );
  }

  @Test
  public void excelOptionsThatSpanFilesFallBackToTheGenericStep() throws Exception {
    File dir = excelFolder( 1, 1 );
    ExcelInputMeta limit = excelMeta( dir );
    limit.setRowLimit( 5 );
    assertFalse( ExcelInputSparkOperation.isSupported( trans( "ExcelInput", "x", limit ).findStep( "x" ) ) );
    ExcelInputMeta rowNumber = excelMeta( dir );
    rowNumber.setRowNumberField( "n" );
    assertFalse( ExcelInputSparkOperation.isSupported( trans( "ExcelInput", "x", rowNumber ).findStep( "x" ) ) );
    ExcelInputMeta accepting = excelMeta( dir );
    accepting.setAcceptingFilenames( true );
    assertFalse( ExcelInputSparkOperation.isSupported( trans( "ExcelInput", "x", accepting ).findStep( "x" ) ) );
  }

  // ---------- file list rewrite ----------

  /** Each entry keeps its own settings, also when the list is read more than once (no XMLHandler cache). */
  @Test
  public void entriesKeepTheirOwnSettings() throws Exception {
    JsonInputMeta meta = jsonMeta( tmp.getRoot() );
    meta.allocate( 3, 0 );
    meta.setFileName( new String[] { "/a", "/b", "/c" } );
    meta.setFileMask( new String[] { ".*\\.json", "", ".*\\.js" } );
    meta.setExcludeFileMask( new String[] { "", "skip.*", "" } );
    meta.setFileRequired( new String[] { "Y", "N", "Y" } );
    meta.setIncludeSubFolders( new String[] { "N", "Y", "N" } );
    StepMeta step = trans( "JsonInput", "json", meta ).findStep( "json" );
    for ( int pass = 0; pass < 2; pass++ ) {
      List<StepFileList.Entry> entries = StepFileList.entries( step );
      assertEquals( Arrays.asList( "/a", "/b", "/c" ),
        entries.stream().map( e -> e.name ).collect( Collectors.toList() ) );
      assertEquals( Arrays.asList( ".*\\.json", null, ".*\\.js" ),
        entries.stream().map( e -> e.mask ).collect( Collectors.toList() ) );
      assertEquals( Arrays.asList( null, "skip.*", null ),
        entries.stream().map( e -> e.excludeMask ).collect( Collectors.toList() ) );
      assertEquals( Arrays.asList( true, false, true ),
        entries.stream().map( e -> e.required ).collect( Collectors.toList() ) );
      assertEquals( Arrays.asList( false, true, false ),
        entries.stream().map( e -> e.includeSubfolders ).collect( Collectors.toList() ) );
    }
  }

  @Test
  public void withFilesReplacesTheFileListAndKeepsTheRest() throws Exception {
    TransMeta transMeta = trans( "JsonInput", "json", jsonMeta( tmp.getRoot() ) );
    StepMeta step = transMeta.findStep( "json" );
    StepMeta copy = StepFileList.withFiles( step, Arrays.asList( "/a/one.json", "/b/two.json" ) );
    List<StepFileList.Entry> entries = StepFileList.entries( copy );
    assertEquals( 2, entries.size() );
    assertEquals( "/a/one.json", entries.get( 0 ).name );
    assertEquals( "/b/two.json", entries.get( 1 ).name );
    assertTrue( entries.stream().allMatch( e -> e.required && !e.includeSubfolders && e.mask == null ) );
    assertEquals( step.getName(), copy.getName() );
    assertTrue( copy.getParentTransMeta() == transMeta );
    assertEquals( 3, ( (JsonInputMeta) copy.getStepMetaInterface() ).getInputFields().length );
  }
}
