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

import com.google.common.collect.ImmutableSet;
import com.google.common.io.Resources;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.spi.RowUtil;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.exception.KettleMissingPluginsException;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.core.exception.KettleXMLException;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.value.timestamp.SimpleTimestampFormat;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.fileinput.text.TextFileFilter;
import org.pentaho.di.trans.steps.fileinput.text.TextFileInputMeta;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.URL;
import java.nio.file.Files;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.spark.sql.functions.col;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.core.Is.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.hamcrest.MockitoHamcrest.argThat;

@SuppressWarnings( "unchecked" ) @RunWith( MockitoJUnitRunner.class )
public class FileInputSparkOperationTest extends BaseSparkTest {

  public static final URL GDP_SMALL = Resources.getResource( "gdpSmall.csv" );
  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();
  FileInputSparkOperation fileInputOp;
  @Mock Subscriber subscriber;
  MetricsAccumulator metricsAccumulator;
  @Mock SparkOperation outputSparkOperation;
  @Mock ExecutionContext executionContext;
  @Captor ArgumentCaptor<CompletableFuture<Dataset<Row>>> outputCaptor;

  @Before public void init() throws KettlePluginException {
    metricsAccumulator = new MetricsAccumulator( javaSparkContext, "FileIn" );
    when( pluginRegistry.getOperationFactoryByStepId( "HadoopFileInputPlugin" ) )
      .thenReturn( FileInputSparkOperation.factory() );
  }

  @Test public void testSimpleIn() throws Exception {
    TransMeta meta = getTransMeta( "FileInOut.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );

    File input = setFileParameters( meta, "inputStepName.csv" );

    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );
    Operation operation = getOperation( transformation, id );
    setupSubscriber();
    fileInputOp = new FileInputSparkOperation( operation, transformation, stepMeta, javaSparkContext, executionContext );
    fileInputOp.apply( subscriber );

    verify( subscriber ).addDatasetOutput( any( SparkOperation.class ), outputCaptor.capture() );

    long inputLines = Files.lines( input.toPath() ).count();
    assertThat( outputCaptor.getValue().get( 1, TimeUnit.SECONDS ).count(), equalTo( inputLines ) );
  }

  @Test public void testWithMixedCharacters() throws Exception {
    TransMeta meta = getTransMeta( "FileInOut.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );

    File input = setFileParameters( meta, "inputStepName, with we!rd_$tuff in name.csv" );

    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );
    Operation operation = getOperation( transformation, id );
    setupSubscriber();

    // Always using SparkContext.textFile()
    fileInputOp = new FileInputSparkOperation( operation, stepMeta, javaSparkContext );
    fileInputOp.apply( subscriber );

    verify( subscriber ).addDatasetOutput( any( SparkOperation.class ), outputCaptor.capture() );
    long inputLines = Files.lines( input.toPath() ).count();
    assertThat( outputCaptor.getValue().get( 1, TimeUnit.SECONDS ).count(), equalTo( inputLines ) );
  }

  @Test public void testWithDefaultReadAction() throws Exception {
    TransMeta meta = getTransMeta( "FileInOut.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );

    File input = setFileParameters( meta, "inputStepName.csv" );

    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );
    Operation operation = getOperation( transformation, id );
    setupSubscriber();

    // Always using SparkContext.textFile()
    fileInputOp = new FileInputSparkOperation( operation, stepMeta, javaSparkContext );
    fileInputOp.apply( subscriber );

    verify( subscriber ).addDatasetOutput( any( SparkOperation.class ), outputCaptor.capture() );
    long inputLines = Files.lines( input.toPath() ).count();
    assertThat( outputCaptor.getValue().get( 1, TimeUnit.SECONDS ).count(), equalTo( inputLines ) );
  }

  private File setFileParameters( TransMeta meta, String inputFile ) throws IOException {
    File input = temporaryFolder.newFile( inputFile );
    Resources.copy( GDP_SMALL, new FileOutputStream( input ) );
    meta.setVariable( "input_file", input.getAbsolutePath() );
    File output = temporaryFolder.newFile( "outputStepName.csv" );
    meta.setVariable( "output_file", output.getAbsolutePath() );

    meta.setVariable( "separator", "," );
    meta.setVariable( "enclosure", "\"" );
    meta.setVariable( "escape", "" );

    return input;
  }

  private Operation getOperation( Transformation transformation, String id ) {
    return transformation.getOperations().stream()
      .filter( op -> op.getId().equals( id ) )
      .findFirst().orElseThrow( AssertionError::new );
  }

  @Test public void testReadCsvAsSparkDataset() throws KettleXMLException, KettleMissingPluginsException,
    ParseException {
    TransMeta meta = getTransMeta( "allFeatures.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );
    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );
    Operation operation = getOperation( transformation, id );

    doAnswer( runRunnable() ).when( subscriber ).registerDriverAction( any( Runnable.class ) );
    doReturn( metricsAccumulator ).when( subscriber ).getMetricsAccumulator();

    // Using an empty actions map should force use of the DEFAULT_FILE_ACTION, which
    // will read using SparkContext.textFile()
    fileInputOp = new FileInputSparkOperation( operation, stepMeta, javaSparkContext );
    fileInputOp.apply( subscriber );

    RowMetaInterface rowMeta = MetaHelper.getRowMeta( meta, id );

    SimpleDateFormat format = new SimpleDateFormat( "MM-dd-yyyy" );
    SimpleTimestampFormat timestampFormat = new SimpleTimestampFormat( "MM/dd/yyyy HH:mm" );

    Row enclosed = RowFactory
      .create( "Pacific", "EAS | enclosed", 1960L, 155758351823.075, format.parse( "04-01-1999" ),
        timestampFormat.parse( "01/11/1111 01:11" ) );
    Row escaped = RowFactory.create( "Pacific", "\\'EAS escaped", 1961L, 154708338465.853, format.parse( "04-02-2010" ),
      timestampFormat.parse( "02/22/2222 02:22" ) );
    Row plain = RowFactory.create( "Atlantic", "EAS", 1962L, 157362477583.001, format.parse( "12-30-2000" ),
      timestampFormat.parse( "04/04/4444 04:44" ) );
    verify( subscriber ).setDatasetOutput( outputCaptor.capture() );

    verify( subscriber, times( 1 ) )
      .setDatasetOutput( argThat( matchFutureDataset( enclosed, escaped, plain ) ) );
  }

  @Test public void testReadFixedWidth() throws KettleXMLException, KettleMissingPluginsException {
    Locale.setDefault( Locale.US );
    TransMeta meta = getTransMeta( "fixedWidth.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );
    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );
    Operation operation = getOperation( transformation, id );

    doAnswer( runRunnable() ).when( subscriber ).registerDriverAction( any( Runnable.class ) );
    doReturn( metricsAccumulator ).when( subscriber ).getMetricsAccumulator();

    // Using an empty actions map should force use of the DEFAULT_FILE_ACTION, which
    // will read using SparkContext.textFile()
    fileInputOp = new FileInputSparkOperation( operation, stepMeta, javaSparkContext );
    fileInputOp.apply( subscriber );

    RowMetaInterface rowMeta = MetaHelper.getRowMeta( meta, id );

    Row one = RowFactory.create( "Pacific", "EAS enclosed", 1960L, 155758351823.075 );
    Row two = RowFactory.create( "Pacific", "EAS escaped", 1961L, 154708338465.853 );
    Row three = RowFactory.create( "PacificErr", "Row|EAS", 1961L, 154708338465.853 );
    Row four = RowFactory.create( "Atlantic", "EAS", 1962L, 157362477583.001 );

    verify( subscriber, times( 1 ) )
      .setDatasetOutput( argThat( matchFutureDataset( one, two, three, four ) ) );
  }

  @Test
  public void testBuildFilterExpressionNegativeFilter() throws Exception {
    TransMeta meta = getTransMeta( "FileInOut.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );

    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );
    Operation operation = getOperation( transformation, id );
    setupSubscriber();

    fileInputOp = new FileInputSparkOperation( operation, stepMeta, javaSparkContext );

    String[] columns = new String[] { "colA", "colB" };
    TextFileFilter[] filters = new TextFileFilter[] {
      new TextFileFilter( -1, "AAA001", false, false )
    };

    Column filterExpression = fileInputOp.buildFilterExpression( columns, filters );
    Column expectedExpression = col( columns[ 0 ] ).notEqual( filters[ 0 ].getFilterString() )
      .and( col( columns[ 1 ] ).notEqual( filters[ 0 ].getFilterString() ) );
    assertEquals( expectedExpression, filterExpression );
  }

  @Test
  public void testBuildFilterExpressionNegativeFilters() throws Exception {
    TransMeta meta = getTransMeta( "FileInOut.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );

    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );
    Operation operation = getOperation( transformation, id );
    setupSubscriber();

    fileInputOp = new FileInputSparkOperation( operation, stepMeta, javaSparkContext );

    String[] columns = new String[] { "colA", "colB" };
    TextFileFilter[] filters = new TextFileFilter[] {
      new TextFileFilter( -1, "AAA001", false, false ),
      new TextFileFilter( -1, "AAA002", false, false )
    };

    Column filterExpression = fileInputOp.buildFilterExpression( columns, filters );
    Column expectedExpression = ( col( columns[ 0 ] ).notEqual( filters[ 0 ].getFilterString() )
      .and( col( columns[ 1 ] ).notEqual( filters[ 0 ].getFilterString() ) ) )
      .and( ( col( columns[ 0 ] ).notEqual( filters[ 1 ].getFilterString() ) )
        .and( col( columns[ 1 ] ).notEqual( filters[ 1 ].getFilterString() ) ) );
    assertEquals( expectedExpression, filterExpression );
  }

  @Test
  public void testBuildFilterExpressionPositiveFilter() throws Exception {
    TransMeta meta = getTransMeta( "FileInOut.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );

    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );
    Operation operation = getOperation( transformation, id );
    setupSubscriber();

    fileInputOp = new FileInputSparkOperation( operation, stepMeta, javaSparkContext );

    String[] columns = new String[] { "colA", "colB" };
    TextFileFilter[] filters = new TextFileFilter[] {
      new TextFileFilter( -1, "AAA001", false, true )
    };

    Column filterExpression = fileInputOp.buildFilterExpression( columns, filters );
    Column expectedExpression = col( columns[ 0 ] ).equalTo( filters[ 0 ].getFilterString() )
      .or( col( columns[ 1 ] ).equalTo( filters[ 0 ].getFilterString() ) );
    assertEquals( expectedExpression, filterExpression );
  }

  @Test
  public void testBuildFilterExpressionPositiveFilters() throws Exception {
    TransMeta meta = getTransMeta( "FileInOut.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );

    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );
    Operation operation = getOperation( transformation, id );
    setupSubscriber();

    fileInputOp = new FileInputSparkOperation( operation, stepMeta, javaSparkContext );

    String[] columns = new String[] { "colA", "colB" };
    TextFileFilter[] filters = new TextFileFilter[] {
      new TextFileFilter( -1, "AAA001", false, true ),
      new TextFileFilter( -1, "AAA002", false, true )
    };

    Column filterExpression = fileInputOp.buildFilterExpression( columns, filters );
    Column expectedExpression = ( col( columns[ 0 ] ).equalTo( filters[ 0 ].getFilterString() )
      .or( col( columns[ 1 ] ).equalTo( filters[ 0 ].getFilterString() ) ) )
      .or( ( col( columns[ 0 ] ).equalTo( filters[ 1 ].getFilterString() ) )
        .or( col( columns[ 1 ] ).equalTo( filters[ 1 ].getFilterString() ) ) );
    assertEquals( expectedExpression, filterExpression );
  }

  @Test
  public void testBuildFilterExpressionNegativeFilterSubstring() throws Exception {
    TransMeta meta = getTransMeta( "FileInOut.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );

    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );
    Operation operation = getOperation( transformation, id );
    setupSubscriber();

    fileInputOp = new FileInputSparkOperation( operation, stepMeta, javaSparkContext );

    String[] columns = new String[] { "colA", "colB" };
    TextFileFilter[] filters = new TextFileFilter[] {
      new TextFileFilter( 2, "A001", false, false )
    };

    Column filterExpression = fileInputOp.buildFilterExpression( columns, filters );
    Column expectedExpression = col( columns[ 0 ] )
      .substr( filters[ 0 ].getFilterPosition() + 1, filters[ 0 ].getFilterString().length() )
      .notEqual( filters[ 0 ].getFilterString() )
      .and( col( columns[ 1 ] )
        .substr( filters[ 0 ].getFilterPosition() + 1, filters[ 0 ].getFilterString().length() )
        .notEqual( filters[ 0 ].getFilterString() ) );
    assertEquals( expectedExpression, filterExpression );
  }

  @Test
  public void testBuildFilterExpressionNegativeFiltersSubstring() throws Exception {
    TransMeta meta = getTransMeta( "FileInOut.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );

    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );
    Operation operation = getOperation( transformation, id );
    setupSubscriber();

    fileInputOp = new FileInputSparkOperation( operation, stepMeta, javaSparkContext );

    String[] columns = new String[] { "colA", "colB" };
    TextFileFilter[] filters = new TextFileFilter[] {
      new TextFileFilter( 2, "A001", false, false ),
      new TextFileFilter( 4, "02", false, false )
    };

    Column filterExpression = fileInputOp.buildFilterExpression( columns, filters );
    Column expectedExpression = col( columns[ 0 ] )
      .substr( filters[ 0 ].getFilterPosition() + 1, filters[ 0 ].getFilterString().length() )
      .notEqual( filters[ 0 ].getFilterString() )
      .and( col( columns[ 1 ] )
        .substr( filters[ 0 ].getFilterPosition() + 1, filters[ 0 ].getFilterString().length() )
        .notEqual( filters[ 0 ].getFilterString() ) )
      .and(
        col( columns[ 0 ] )
          .substr( filters[ 1 ].getFilterPosition() + 1, filters[ 1 ].getFilterString().length() )
          .notEqual( filters[ 1 ].getFilterString() )
          .and( col( columns[ 1 ] )
            .substr( filters[ 1 ].getFilterPosition() + 1, filters[ 1 ].getFilterString().length() )
            .notEqual( filters[ 1 ].getFilterString() ) )
      );
    assertEquals( expectedExpression, filterExpression );
  }

  @Test
  public void testBuildFilterExpressionPositiveFilterSubstring() throws Exception {
    TransMeta meta = getTransMeta( "FileInOut.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );

    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );
    Operation operation = getOperation( transformation, id );
    setupSubscriber();

    fileInputOp = new FileInputSparkOperation( operation, stepMeta, javaSparkContext );

    String[] columns = new String[] { "colA", "colB" };
    TextFileFilter[] filters = new TextFileFilter[] {
      new TextFileFilter( 2, "A001", false, true )
    };

    Column filterExpression = fileInputOp.buildFilterExpression( columns, filters );
    Column expectedExpression = col( columns[ 0 ] )
      .substr( filters[ 0 ].getFilterPosition() + 1, filters[ 0 ].getFilterString().length() )
      .equalTo( filters[ 0 ].getFilterString() )
      .or( col( columns[ 1 ] )
        .substr( filters[ 0 ].getFilterPosition() + 1, filters[ 0 ].getFilterString().length() )
        .equalTo( filters[ 0 ].getFilterString() ) );
    assertEquals( expectedExpression, filterExpression );
  }

  @Test
  public void testBuildFilterExpressionPositiveFiltersSubstring() throws Exception {
    TransMeta meta = getTransMeta( "FileInOut.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );

    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );
    Operation operation = getOperation( transformation, id );
    setupSubscriber();

    fileInputOp = new FileInputSparkOperation( operation, stepMeta, javaSparkContext );

    String[] columns = new String[] { "colA", "colB" };
    TextFileFilter[] filters = new TextFileFilter[] {
      new TextFileFilter( 2, "A001", false, true ),
      new TextFileFilter( 4, "02", false, true )
    };

    Column filterExpression = fileInputOp.buildFilterExpression( columns, filters );
    Column expectedExpression = col( columns[ 0 ] )
      .substr( filters[ 0 ].getFilterPosition() + 1, filters[ 0 ].getFilterString().length() )
      .equalTo( filters[ 0 ].getFilterString() )
      .or( col( columns[ 1 ] )
        .substr( filters[ 0 ].getFilterPosition() + 1, filters[ 0 ].getFilterString().length() )
        .equalTo( filters[ 0 ].getFilterString() ) )
      .or(
        col( columns[ 0 ] )
          .substr( filters[ 1 ].getFilterPosition() + 1, filters[ 1 ].getFilterString().length() )
          .equalTo( filters[ 1 ].getFilterString() )
          .or( col( columns[ 1 ] )
            .substr( filters[ 1 ].getFilterPosition() + 1, filters[ 1 ].getFilterString().length() )
            .equalTo( filters[ 1 ].getFilterString() ) )
      );
    assertEquals( expectedExpression, filterExpression );
  }

  @Test
  public void testBuildFilterExpressionNegativeAndPositiveFilter() throws Exception {
    TransMeta meta = getTransMeta( "FileInOut.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );

    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );
    Operation operation = getOperation( transformation, id );
    setupSubscriber();

    fileInputOp = new FileInputSparkOperation( operation, stepMeta, javaSparkContext );

    String[] columns = new String[] { "colA", "colB" };
    TextFileFilter[] filters = new TextFileFilter[] {
      new TextFileFilter( -1, "AAA001", false, false ),
      new TextFileFilter( -1, "AAA002", false, true )
    };

    Column filterExpression = fileInputOp.buildFilterExpression( columns, filters );
    Column expectedExpression = ( col( columns[ 0 ] ).notEqual( filters[ 0 ].getFilterString() )
      .and( col( columns[ 1 ] ).notEqual( filters[ 0 ].getFilterString() ) ) )
      .and(
        col( columns[ 0 ] ).equalTo( filters[ 1 ].getFilterString() )
          .or( col( columns[ 1 ] ).equalTo( filters[ 1 ].getFilterString() ) )
      );
    assertEquals( expectedExpression, filterExpression );
  }

  @Test
  public void testBuildFilterExpressionNegativeAndPositiveFilters() throws Exception {
    TransMeta meta = getTransMeta( "FileInOut.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );

    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );
    Operation operation = getOperation( transformation, id );
    setupSubscriber();

    fileInputOp = new FileInputSparkOperation( operation, stepMeta, javaSparkContext );

    String[] columns = new String[] { "colA", "colB" };
    TextFileFilter[] filters = new TextFileFilter[] {
      new TextFileFilter( -1, "AAA001", false, false ),
      new TextFileFilter( 0, "AAA002", false, true ),
      new TextFileFilter( 0, "AAA003", false, false ),
      new TextFileFilter( -1, "AAA004", false, true )
    };

    Column filterExpression = fileInputOp.buildFilterExpression( columns, filters );
    Column expectedExpression = ( col( columns[ 0 ] ).notEqual( filters[ 0 ].getFilterString() )
      .and( col( columns[ 1 ] ).notEqual( filters[ 0 ].getFilterString() ) ) )
      .and( ( col( columns[ 0 ] ).notEqual( filters[ 2 ].getFilterString() ) )
        .and( col( columns[ 1 ] ).notEqual( filters[ 2 ].getFilterString() ) ) )
      .and(
        ( col( columns[ 0 ] ).equalTo( filters[ 1 ].getFilterString() )
          .or( col( columns[ 1 ] ).equalTo( filters[ 1 ].getFilterString() ) ) )
          .or( ( col( columns[ 0 ] ).equalTo( filters[ 3 ].getFilterString() ) )
            .or( col( columns[ 1 ] ).equalTo( filters[ 3 ].getFilterString() ) ) )
      );
    assertEquals( expectedExpression, filterExpression );
  }

  @Test
  public void testBuildFilterExpressionNegativeAndPositiveFilterSubstring() throws Exception {
    TransMeta meta = getTransMeta( "FileInOut.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );

    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );
    Operation operation = getOperation( transformation, id );
    setupSubscriber();

    fileInputOp = new FileInputSparkOperation( operation, stepMeta, javaSparkContext );

    String[] columns = new String[] { "colA", "colB" };
    TextFileFilter[] filters = new TextFileFilter[] {
      new TextFileFilter( 2, "A001", false, true ),
      new TextFileFilter( 4, "03", false, false )
    };

    Column filterExpression = fileInputOp.buildFilterExpression( columns, filters );
    Column expectedExpression = ( col( columns[ 0 ] )
      .substr( filters[ 1 ].getFilterPosition() + 1, filters[ 1 ].getFilterString().length() )
      .notEqual( filters[ 1 ].getFilterString() )
      .and( col( columns[ 1 ] )
        .substr( filters[ 1 ].getFilterPosition() + 1, filters[ 1 ].getFilterString().length() )
        .notEqual( filters[ 1 ].getFilterString() ) ) )
      .and(
        col( columns[ 0 ] )
          .substr( filters[ 0 ].getFilterPosition() + 1, filters[ 0 ].getFilterString().length() )
          .equalTo( filters[ 0 ].getFilterString() )
          .or( col( columns[ 1 ] )
            .substr( filters[ 0 ].getFilterPosition() + 1, filters[ 0 ].getFilterString().length() )
            .equalTo( filters[ 0 ].getFilterString() ) )
      );
    assertEquals( expectedExpression, filterExpression );
  }

  @Test
  public void testBuildFilterExpressionNegativeAndPositiveFiltersSubstring() throws Exception {
    TransMeta meta = getTransMeta( "FileInOut.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );

    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );
    Operation operation = getOperation( transformation, id );
    setupSubscriber();

    fileInputOp = new FileInputSparkOperation( operation, stepMeta, javaSparkContext );

    String[] columns = new String[] { "colA", "colB" };
    TextFileFilter[] filters = new TextFileFilter[] {
      new TextFileFilter( 2, "A001", false, true ),
      new TextFileFilter( 4, "03", false, false ),
      new TextFileFilter( 3, "002", false, false ),
      new TextFileFilter( 5, "5", false, true )
    };

    Column filterExpression = fileInputOp.buildFilterExpression( columns, filters );
    Column expectedExpression = ( col( columns[ 0 ] )
      .substr( filters[ 1 ].getFilterPosition() + 1, filters[ 1 ].getFilterString().length() )
      .notEqual( filters[ 1 ].getFilterString() )
      .and( col( columns[ 1 ] )
        .substr( filters[ 1 ].getFilterPosition() + 1, filters[ 1 ].getFilterString().length() )
        .notEqual( filters[ 1 ].getFilterString() ) )
      .and(
        col( columns[ 0 ] )
          .substr( filters[ 2 ].getFilterPosition() + 1, filters[ 2 ].getFilterString().length() )
          .notEqual( filters[ 2 ].getFilterString() )
          .and( col( columns[ 1 ] )
            .substr( filters[ 2 ].getFilterPosition() + 1, filters[ 2 ].getFilterString().length() )
            .notEqual( filters[ 2 ].getFilterString() ) )
      )
    )
      .and(
        col( columns[ 0 ] )
          .substr( filters[ 0 ].getFilterPosition() + 1, filters[ 0 ].getFilterString().length() )
          .equalTo( filters[ 0 ].getFilterString() )
          .or( col( columns[ 1 ] )
            .substr( filters[ 0 ].getFilterPosition() + 1, filters[ 0 ].getFilterString().length() )
            .equalTo( filters[ 0 ].getFilterString() ) )
          .or(
            col( columns[ 0 ] )
              .substr( filters[ 3 ].getFilterPosition() + 1, filters[ 3 ].getFilterString().length() )
              .equalTo( filters[ 3 ].getFilterString() )
              .or( col( columns[ 1 ] )
                .substr( filters[ 3 ].getFilterPosition() + 1, filters[ 3 ].getFilterString().length() )
                .equalTo( filters[ 3 ].getFilterString() ) )
          )
      );
    assertEquals( expectedExpression, filterExpression );
  }

  @Test
  public void testBuildMixedFilterExpression() throws Exception {
    TransMeta meta = getTransMeta( "FileInOut.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );

    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );
    Operation operation = getOperation( transformation, id );
    setupSubscriber();

    fileInputOp = new FileInputSparkOperation( operation, stepMeta, javaSparkContext );

    String[] columns = new String[] { "colA", "colB" };
    TextFileFilter[] filters = new TextFileFilter[] {
      new TextFileFilter( 0, "AAA006", false, true ),
      new TextFileFilter( -1, "AAA007", false, false ),
      new TextFileFilter( 2, "A001", false, true ),
      new TextFileFilter( 4, "03", false, false ),
      new TextFileFilter( -1, "AAA008", false, false ),
      new TextFileFilter( 3, "002", false, false ),
      new TextFileFilter( 0, "AAA004", false, true ),
      new TextFileFilter( 5, "5", false, true ),
      new TextFileFilter( -1, "AAA004", false, false )
    };

    Column filterExpression = fileInputOp.buildFilterExpression( columns, filters );
    Column expectedExpression = ( col( columns[ 0 ] ).notEqual( filters[ 1 ].getFilterString() )
      .and( col( columns[ 1 ] ).notEqual( filters[ 1 ].getFilterString() ) )
      .and( col( columns[ 0 ] )
        .substr( filters[ 3 ].getFilterPosition() + 1, filters[ 3 ].getFilterString().length() )
        .notEqual( filters[ 3 ].getFilterString() )
        .and( col( columns[ 1 ] )
          .substr( filters[ 3 ].getFilterPosition() + 1, filters[ 3 ].getFilterString().length() )
          .notEqual( filters[ 3 ].getFilterString() ) ) )
      .and( col( columns[ 0 ] ).notEqual( filters[ 4 ].getFilterString() )
        .and( col( columns[ 1 ] ).notEqual( filters[ 4 ].getFilterString() ) ) )
      .and( col( columns[ 0 ] )
        .substr( filters[ 5 ].getFilterPosition() + 1, filters[ 5 ].getFilterString().length() )
        .notEqual( filters[ 5 ].getFilterString() )
        .and( col( columns[ 1 ] )
          .substr( filters[ 5 ].getFilterPosition() + 1, filters[ 5 ].getFilterString().length() )
          .notEqual( filters[ 5 ].getFilterString() ) ) )
      .and( col( columns[ 0 ] ).notEqual( filters[ 8 ].getFilterString() )
        .and( col( columns[ 1 ] ).notEqual( filters[ 8 ].getFilterString() ) ) )
    ).and(
      col( columns[ 0 ] ).equalTo( filters[ 0 ].getFilterString() )
        .or( col( columns[ 1 ] ).equalTo( filters[ 0 ].getFilterString() ) )
        .or( col( columns[ 0 ] )
          .substr( filters[ 2 ].getFilterPosition() + 1, filters[ 2 ].getFilterString().length() )
          .equalTo( filters[ 2 ].getFilterString() )
          .or( col( columns[ 1 ] )
            .substr( filters[ 2 ].getFilterPosition() + 1, filters[ 2 ].getFilterString().length() )
            .equalTo( filters[ 2 ].getFilterString() ) ) )
        .or( col( columns[ 0 ] ).equalTo( filters[ 6 ].getFilterString() )
          .or( col( columns[ 1 ] ).equalTo( filters[ 6 ].getFilterString() ) ) )
        .or( col( columns[ 0 ] )
          .substr( filters[ 7 ].getFilterPosition() + 1, filters[ 7 ].getFilterString().length() )
          .equalTo( filters[ 7 ].getFilterString() )
          .or( col( columns[ 1 ] )
            .substr( filters[ 7 ].getFilterPosition() + 1, filters[ 7 ].getFilterString().length() )
            .equalTo( filters[ 7 ].getFilterString() ) ) )
    );
    assertEquals( expectedExpression, filterExpression );
  }

  public void setupSubscriber() {
    doAnswer( runRunnable() ).when( subscriber ).registerDriverAction( any( Runnable.class ) );
    doAnswer( invocation -> {
      SparkOperation op = (SparkOperation) invocation.getArguments()[ 0 ];
      assertSame( outputSparkOperation, op );
      CompletableFuture<Dataset<Row>> rdd = (CompletableFuture<Dataset<Row>>) invocation.getArguments()[ 1 ];

      List<Row> rows = rdd.get().collectAsList();
      assertThat( rows.size(), is( 99 ) );
      long
        caribbeanCount =
        rows.stream().filter(
          row -> RowUtil.getObjects( row )[ 0 ].equals( "Caribbean small states" ) ).count();
      assertThat( caribbeanCount, is( 52L ) );
      return null;
    } ).when( subscriber ).addDatasetOutput( any( SparkOperation.class ), any( CompletableFuture.class ) );
    when( subscriber.getExpectedOutputs() ).thenReturn( ImmutableSet.of( outputSparkOperation ) );
    doAnswer( invocation -> {
      CompletableFuture<Dataset<Row>> rdd = (CompletableFuture<Dataset<Row>>) invocation.getArguments()[ 0 ];
      subscriber.getExpectedOutputs().forEach( output -> subscriber.addDatasetOutput( output, rdd ) );
      return null;
    } ).when( subscriber ).setDatasetOutput( any( CompletableFuture.class ) );
    doReturn( metricsAccumulator ).when( subscriber ).getMetricsAccumulator();
  }

  @Test public void substituteEnvironmentVariables()
    throws KettleXMLException, KettleMissingPluginsException, ParseException {
    TransMeta meta = getTransMeta( "allFeatures.ktr" );
    meta.setVariable( "separator", "," );
    Transformation transformation = TransMetaConverter.convert( meta );
    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );
    Operation operation = getOperation( transformation, id );

    doAnswer( runRunnable() ).when( subscriber ).registerDriverAction( any( Runnable.class ) );
    doReturn( metricsAccumulator ).when( subscriber ).getMetricsAccumulator();

    // Using an empty actions map should force use of the DEFAULT_FILE_ACTION, which
    // will read using SparkContext.textFile()
    fileInputOp = new FileInputSparkOperation( operation, stepMeta, javaSparkContext );
    fileInputOp.apply( subscriber );

    RowMetaInterface rowMeta = MetaHelper.getRowMeta( meta, id );

    SimpleDateFormat format = new SimpleDateFormat( "MM-dd-yyyy" );
    SimpleTimestampFormat timestampFormat = new SimpleTimestampFormat( "MM/dd/yyyy HH:mm" );

    Row enclosed = RowFactory
      .create( "Pacific", "EAS | enclosed", 1960L, 155758351823.075, format.parse( "04-01-1999" ),
        timestampFormat.parse( "01/11/1111 01:11" ) );
    Row escaped =
      RowFactory.create( "Pacific", "\\'EAS escaped", 1961L, 154708338465.853, format.parse( "04-02-2010" ),
        timestampFormat.parse( "02/22/2222 02:22" ) );
    Row plain = RowFactory.create( "Atlantic", "EAS", 1962L, 157362477583.001, format.parse( "12-30-2000" ),
      timestampFormat.parse( "04/04/4444 04:44" ) );
    verify( subscriber ).setDatasetOutput( outputCaptor.capture() );

    verify( subscriber, times( 1 ) )
      .setDatasetOutput( argThat( matchFutureDataset( enclosed, escaped, plain ) ) );

  }

  @Test public void testErrorHandlingWhenReadingCsv()
    throws KettleXMLException, KettleMissingPluginsException, ParseException {
    TransMeta meta = getTransMeta( "allFeatures.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );
    String id = "FileIn";
    StepMeta stepMeta = meta.findStep( id );

    TextFileInputMeta fileMeta = MetaHelper.getTypedStepMeta( stepMeta, TextFileInputMeta.class );

    fileMeta.errorCountField = "countField";
    fileMeta.errorFieldsField = "errorField";
    fileMeta.errorTextField = "textField";

    Operation operation = getOperation( transformation, id );

    doAnswer( runRunnable() ).when( subscriber ).registerDriverAction( any( Runnable.class ) );
    doReturn( metricsAccumulator ).when( subscriber ).getMetricsAccumulator();

    fileInputOp = new FileInputSparkOperation( operation, stepMeta, javaSparkContext );
    fileInputOp.apply( subscriber );

    SimpleDateFormat format = new SimpleDateFormat( "MM-dd-yyyy" );
    SimpleTimestampFormat timestampFormat = new SimpleTimestampFormat( "MM/dd/yyyy HH:mm" );

    Row enclosed =
      RowFactory.create( "Pacific", "EAS | enclosed", 1960L, 155758351823.075, format.parse( "04-01-1999" ),
        timestampFormat.parse( "01/11/1111 01:11" ), "null", "null", "null" );
    Row escaped = RowFactory.create( "Pacific", "\\'EAS escaped", 1961L, 154708338465.853, format.parse( "04-02-2010" ),
      timestampFormat.parse( "02/22/2222 02:22" ), "null", "null", "null" );
    Row plain = RowFactory.create( "Atlantic", "EAS", 1962L, 157362477583.001, format.parse( "12-30-2000" ),
      timestampFormat.parse( "04/04/4444 04:44" ), "null", "null", "null" );
    verify( subscriber ).setDatasetOutput( outputCaptor.capture() );

    verify( subscriber, times( 1 ) )
      .setDatasetOutput( argThat( matchFutureDataset( enclosed, escaped, plain ) ) );
  }
}
