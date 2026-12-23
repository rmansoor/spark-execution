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
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.ArgumentCaptor;
import org.pentaho.di.core.Counter;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.Trans;
import org.pentaho.di.trans.TransHopMeta;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.RowAdapter;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.addsequence.AddSequenceMeta;
import org.pentaho.di.trans.steps.csvinput.CsvInputMeta;
import org.pentaho.di.trans.steps.dummytrans.DummyTransMeta;
import org.pentaho.di.trans.steps.rowgenerator.RowGeneratorMeta;
import org.pentaho.di.trans.steps.textfileinput.TextFileInputField;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * CWDI-282: CSV file input, Generate rows and Add sequence run as Spark operations without collecting rows on the
 * driver, with the same results as the Kettle engine.
 */
@SuppressWarnings( "unchecked" )
public class DistributedInputsTest extends BaseSparkTest {

  @Rule public TemporaryFolder tmp = new TemporaryFolder();

  @Before
  public void registerFactories() throws Exception {
    when( pluginRegistry.getOperationFactoryByStepId( "CsvInput" ) ).thenReturn( CsvInputSparkOperation.factory() );
    when( pluginRegistry.getOperationFactoryByStepId( "RowGenerator" ) ).thenReturn( RowGeneratorSparkOperation.factory() );
  }

  // ---------- helpers ----------

  private static TextFileInputField field( String name, int type, String format ) {
    TextFileInputField f = new TextFileInputField( name, -1, -1 );
    f.setType( type );
    f.setFormat( format );
    f.setDecimalSymbol( "." );
    f.setGroupSymbol( "," );
    f.setCurrencySymbol( "$" );
    f.setTrimType( ValueMetaInterface.TRIM_TYPE_NONE );
    return f;
  }

  private CsvInputMeta csvMeta( File file ) {
    CsvInputMeta meta = new CsvInputMeta();
    meta.setDefault();
    meta.setFilename( file.getAbsolutePath() );
    meta.setDelimiter( "," );
    meta.setEnclosure( "\"" );
    meta.setHeaderPresent( true );
    meta.setEncoding( "UTF-8" );
    meta.setLazyConversionActive( false );
    meta.setInputFields( new TextFileInputField[] {
      field( "id", ValueMetaInterface.TYPE_INTEGER, "#" ),
      field( "name", ValueMetaInterface.TYPE_STRING, "" ),
      field( "amount", ValueMetaInterface.TYPE_NUMBER, "#.#" ),
      field( "day", ValueMetaInterface.TYPE_DATE, "yyyy-MM-dd" ) } );
    return meta;
  }

  private File csvFile( int rows ) throws Exception {
    File f = tmp.newFile( "trips.csv" );
    StringBuilder sb = new StringBuilder( "id,name,amount,day\n" );
    for ( int i = 1; i <= rows; i++ ) {
      sb.append( i ).append( ",\"name, " ).append( i ).append( "\"," ).append( i * 1.25 ).append( ",2024-0" )
        .append( 1 + i % 9 ).append( "-1" ).append( i % 10 ).append( '\n' );
    }
    Files.writeString( f.toPath(), sb.toString(), StandardCharsets.UTF_8 );
    return f;
  }

  /** A transformation: source step -> Dummy "out". */
  private static TransMeta trans( String stepId, String stepName, org.pentaho.di.trans.step.StepMetaInterface meta ) {
    TransMeta transMeta = new TransMeta();
    transMeta.setName( "t" );
    StepMeta source = new StepMeta( stepId, stepName, meta );
    StepMeta out = new StepMeta( "Dummy", "out", new DummyTransMeta() );
    transMeta.addStep( source );
    transMeta.addStep( out );
    transMeta.addTransHop( new TransHopMeta( source, out ) );
    return transMeta;
  }

  /** Runs the transformation on the Kettle engine and returns the rows that reach "out". */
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

  private static List<List<Object>> values( Dataset<Row> dataset ) {
    return dataset.collectAsList().stream()
      .map( r -> IntStream.range( 0, r.size() ).mapToObj( r::get ).collect( Collectors.toList() ) )
      .collect( Collectors.toList() );
  }

  private Dataset<Row> output() throws Exception {
    ArgumentCaptor<CompletableFuture<Dataset<Row>>> captor = ArgumentCaptor.forClass( CompletableFuture.class );
    verify( subscriber ).setDatasetOutput( captor.capture() );
    return captor.getValue().get();
  }

  private static Operation operation( Transformation transformation, String id ) {
    return transformation.getOperations().stream().filter( o -> o.getId().equals( id ) ).findFirst().orElseThrow();
  }

  // ---------- CSV file input ----------

  @Test
  public void csvInputMatchesTheKettleEngine() throws Exception {
    File file = csvFile( 500 );
    TransMeta transMeta = trans( "CsvInput", "csv", csvMeta( file ) );
    List<List<Object>> expected = runOnKettle( transMeta );

    Transformation transformation = TransMetaConverter.convert( transMeta );
    StepMeta step = transMeta.findStep( "csv" );
    assertTrue( CsvInputSparkOperation.isSupported( step ) );
    new CsvInputSparkOperation( operation( transformation, "csv" ), transformation, step, javaSparkContext,
      executionContext ).apply( subscriber );

    List<List<Object>> actual = values( output() );
    assertEquals( 500, expected.size() );
    assertEquals( expected, actual );
  }

  @Test
  public void csvInputIsSplitAcrossPartitions() throws Exception {
    File file = csvFile( 20000 );
    sparkSession.conf().set( "spark.sql.files.maxPartitionBytes", "65536" );
    try {
      TransMeta transMeta = trans( "CsvInput", "csv", csvMeta( file ) );
      Transformation transformation = TransMetaConverter.convert( transMeta );
      new CsvInputSparkOperation( operation( transformation, "csv" ), transformation, transMeta.findStep( "csv" ),
        javaSparkContext, executionContext ).apply( subscriber );
      Dataset<Row> out = output();
      assertTrue( "partitions: " + out.rdd().getNumPartitions(), out.rdd().getNumPartitions() > 1 );
      assertEquals( 20000L, out.count() );
    } finally {
      sparkSession.conf().unset( "spark.sql.files.maxPartitionBytes" );
    }
  }

  @Test
  public void csvInputOptionsWithoutASparkEquivalentFallBackToTheGenericStep() throws Exception {
    File file = csvFile( 1 );
    CsvInputMeta grouping = csvMeta( file );
    grouping.getInputFields()[ 2 ].setFormat( "#,##0.00" );
    assertFalse( CsvInputSparkOperation.isSupported( trans( "CsvInput", "csv", grouping ).findStep( "csv" ) ) );

    CsvInputMeta decimalComma = csvMeta( file );
    decimalComma.getInputFields()[ 2 ].setDecimalSymbol( "," );
    assertFalse( CsvInputSparkOperation.isSupported( trans( "CsvInput", "csv", decimalComma ).findStep( "csv" ) ) );

    CsvInputMeta rowNumber = csvMeta( file );
    rowNumber.setRowNumField( "n" );
    assertFalse( CsvInputSparkOperation.isSupported( trans( "CsvInput", "csv", rowNumber ).findStep( "csv" ) ) );

    CsvInputMeta fileName = csvMeta( file );
    fileName.setIncludingFilename( true );
    assertFalse( CsvInputSparkOperation.isSupported( trans( "CsvInput", "csv", fileName ).findStep( "csv" ) ) );

    assertFalse( CsvInputSparkOperation.factory().supports( trans( "CsvInput", "csv", grouping ).findStep( "csv" ) ) );
    assertTrue( CsvInputSparkOperation.factory().supports( trans( "CsvInput", "csv", csvMeta( file ) ).findStep( "csv" ) ) );
  }

  // ---------- Generate rows ----------

  private static RowGeneratorMeta rowGeneratorMeta( String limit ) {
    RowGeneratorMeta meta = new RowGeneratorMeta();
    meta.allocate( 3 );
    meta.setRowLimit( limit );
    meta.setFieldName( new String[] { "n", "label", "day" } );
    meta.setFieldType( new String[] { "Integer", "String", "Date" } );
    meta.setFieldFormat( new String[] { "", "", "yyyy-MM-dd" } );
    meta.setValue( new String[] { "42", "hello", "2024-03-15" } );
    meta.setFieldLength( new int[] { -1, -1, -1 } );
    meta.setFieldPrecision( new int[] { -1, -1, -1 } );
    meta.setCurrency( new String[] { "", "", "" } );
    meta.setDecimal( new String[] { "", "", "" } );
    meta.setGroup( new String[] { "", "", "" } );
    meta.setSetEmptyString( new boolean[] { false, false, false } );
    return meta;
  }

  @Test
  public void generateRowsMatchesTheKettleEngine() throws Exception {
    TransMeta transMeta = trans( "RowGenerator", "gen", rowGeneratorMeta( "2500" ) );
    List<List<Object>> expected = runOnKettle( transMeta );

    Transformation transformation = TransMetaConverter.convert( transMeta );
    StepMeta step = transMeta.findStep( "gen" );
    assertTrue( RowGeneratorSparkOperation.isSupported( step ) );
    new RowGeneratorSparkOperation( operation( transformation, "gen" ), transformation, step, javaSparkContext,
      executionContext ).apply( subscriber );

    assertEquals( 2500, expected.size() );
    assertEquals( expected, values( output() ) );
  }

  @Test
  public void generateRowsWithZeroRowsIsEmpty() throws Exception {
    TransMeta transMeta = trans( "RowGenerator", "gen", rowGeneratorMeta( "0" ) );
    Transformation transformation = TransMetaConverter.convert( transMeta );
    new RowGeneratorSparkOperation( operation( transformation, "gen" ), transformation, transMeta.findStep( "gen" ),
      javaSparkContext, executionContext ).apply( subscriber );
    assertEquals( 0L, output().count() );
  }

  @Test
  public void neverEndingOrTimedGenerateRowsFallsBackToTheGenericStep() {
    RowGeneratorMeta neverEnding = rowGeneratorMeta( "10" );
    neverEnding.setNeverEnding( true );
    assertFalse( RowGeneratorSparkOperation.isSupported( trans( "RowGenerator", "g", neverEnding ).findStep( "g" ) ) );
    RowGeneratorMeta timed = rowGeneratorMeta( "10" );
    timed.setRowTimeField( "now" );
    assertFalse( RowGeneratorSparkOperation.isSupported( trans( "RowGenerator", "g", timed ).findStep( "g" ) ) );
  }

  // ---------- Add sequence ----------

  private static AddSequenceMeta sequenceMeta( String start, String increment, String max ) {
    AddSequenceMeta meta = new AddSequenceMeta();
    meta.setDefault();
    meta.setValuename( "seq" );
    meta.setStartAt( start );
    meta.setIncrementBy( increment );
    meta.setMaxValue( max );
    return meta;
  }

  @Test
  public void sequenceNumbersAcrossPartitionsLikeKettlesCounter() throws Exception {
    TransMeta transMeta = new TransMeta();
    StepMeta source = new StepMeta( "Dummy", "src", new DummyTransMeta() );
    StepMeta seq = new StepMeta( "Sequence", "seq", sequenceMeta( "5", "3", "20" ) );
    transMeta.addStep( source );
    transMeta.addStep( seq );
    transMeta.addTransHop( new TransHopMeta( source, seq ) );
    assertTrue( SequenceSparkOperation.isSupported( seq ) );

    StructType schema = new StructType().add( "v", DataTypes.StringType );
    List<Row> rows = IntStream.range( 0, 37 ).mapToObj( i -> RowFactory.create( "r" + i ) ).collect( Collectors.toList() );
    Dataset<Row> input = sparkSession.createDataFrame( rows, schema ).repartition( 4 ).sortWithinPartitions( "v" );
    List<Object> inputOrder = input.collectAsList().stream().map( r -> r.get( 0 ) ).collect( Collectors.toList() );
    doReturn( Optional.of( input ) ).when( subscriber ).getDatasetInput();

    Transformation transformation = TransMetaConverter.convert( transMeta );
    new SequenceSparkOperation( operation( transformation, "seq" ), transformation, seq, javaSparkContext,
      executionContext ).apply( subscriber );
    List<Row> out = output().collectAsList();

    Counter counter = new Counter( 5, 3, 20 );
    assertEquals( 37, out.size() );
    for ( int i = 0; i < out.size(); i++ ) {
      assertEquals( "row " + i, inputOrder.get( i ), out.get( i ).get( 0 ) );
      assertEquals( "row " + i, counter.next(), out.get( i ).getLong( 1 ) );
    }
  }

  @Test
  public void sequenceValueFormulaMatchesKettlesCounter() {
    long[][] cases = { { 1, 1, 999999999 }, { 5, 3, 20 }, { 0, 7, 6 }, { 10, 10, 10 }, { 100, 1, 50 } };
    for ( long[] c : cases ) {
      Counter counter = new Counter( c[ 0 ], c[ 1 ], c[ 2 ] );
      for ( long n = 0; n < 200; n++ ) {
        assertEquals( Arrays.toString( c ) + " n=" + n, counter.next(),
          SequenceSparkOperation.valueAt( n, c[ 0 ], c[ 1 ], c[ 2 ] ) );
      }
    }
  }

  @Test
  public void databaseSequencesAndSharedCountersFallBackToTheGenericStep() {
    AddSequenceMeta database = sequenceMeta( "1", "1", "999999999" );
    database.setUseDatabase( true );
    database.setUseCounter( false );
    assertFalse( SequenceSparkOperation.isSupported( new StepMeta( "Sequence", "s", database ) ) );
    AddSequenceMeta shared = sequenceMeta( "1", "1", "999999999" );
    shared.setCounterName( "orders" );
    assertFalse( SequenceSparkOperation.isSupported( new StepMeta( "Sequence", "s", shared ) ) );
    AddSequenceMeta countingDown = sequenceMeta( "100", "-1", "999999999" );
    assertFalse( SequenceSparkOperation.isSupported( new StepMeta( "Sequence", "s", countingDown ) ) );
    assertTrue( SequenceSparkOperation.isSupported( new StepMeta( "Sequence", "s", sequenceMeta( "1", "1", "9" ) ) ) );
  }
}
