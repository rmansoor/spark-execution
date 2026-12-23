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

import com.google.common.collect.ImmutableMap;
import com.google.common.io.Resources;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.functions.FileOutputContentFunction;
import com.pentaho.di.engine.spark.spi.ConfigurableFunction;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.trans.steps.textfileoutput.TextFileOutputMetaDelegatorForTesting;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.textfileoutput.TextFileOutputMeta;

import java.io.File;
import java.io.FileOutputStream;
import java.net.URI;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class FileOutputSparkOperationTest extends BaseSparkTest {
  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();
  FileOutputSparkOperation fileOutputSparkOp;
  @Mock Subscriber fileInputSubscriber;
  @Mock Subscriber fileOutputSubscriber;
  @Mock Operation operation;
  @Mock Consumer<Dataset<Row>> localFileSaveAction;
  @Mock Consumer<Dataset<Row>> sparkSaveAction;
  @Captor ArgumentCaptor<CompletableFuture<Dataset<Row>>> inputDataCaptor;
  @Mock SparkEngineContext executionContext;
  StepMeta stepMeta;
  TransMeta transMeta;


  @Override
  @Before
  public void before() throws Exception {
    super.before();

    transMeta = getTransMeta( "FileInOut.ktr" );
    MetricsAccumulator metricsAccumulator = new MetricsAccumulator( javaSparkContext, "FileOut" );

    // Set paths via variables
    File input = temporaryFolder.newFile( "inputStepName.csv" );
    Resources.copy( this.getClass().getClassLoader().getResource( "gdpSmall.csv" ), new FileOutputStream( input ) );
    File output = temporaryFolder.newFile( "outputStepName" );

    //remove the file
    output.delete();

    stepMeta = Objects.requireNonNull( transMeta.findStep( "FileOut" ) );

    Transformation transformation =
      (org.pentaho.di.engine.model.Transformation) TransMetaConverter.convert( transMeta );

    //replace windows Path Separator
    transMeta.setVariable( "input_file", input.getAbsolutePath() );
    transMeta.setVariable( "output_file", output.getAbsolutePath().replace( '\\', '/' ) );
    transMeta.setVariable( "separator", "," );
    transMeta.setVariable( "enclosure", "\"" );
    transMeta.setVariable( "escape", "" );

    String fileInOpId = "FileIn";
    Operation fileInOperation = new org.pentaho.di.engine.model.Operation( fileInOpId, transformation );

    FileInputSparkOperation fileInputSparkOp = new FileInputSparkOperation(
      fileInOperation,
      transformation,
      transMeta.findStep( fileInOpId ),
      javaSparkContext,
      executionContext
    );

    Operation fileOutOperation = transformation.getOperations().stream()
      .filter( o -> o.getHopsOut().isEmpty() )
      .findFirst()
      .orElseThrow( () -> new RuntimeException( "Failed to find terminal op" ) );
    fileOutputSparkOp =
      new FileOutputSparkOperation( fileOutOperation, transformation, stepMeta, javaSparkContext, executionContext );

    doAnswer( runRunnable() ).when( fileInputSubscriber ).registerDriverAction( any( Runnable.class ) );
    doAnswer( runRunnable() ).when( fileOutputSubscriber ).registerDriverAction( any( Runnable.class ) );
    doReturn( metricsAccumulator ).when( fileInputSubscriber ).getMetricsAccumulator();
    //because of the ser
    doReturn( new MetricsAccumulator( javaSparkContext, "FileOut" ) ).when( fileOutputSubscriber )
      .getMetricsAccumulator();

    fileInputSparkOp.apply( fileInputSubscriber );
    verify( fileInputSubscriber ).setDatasetOutput( inputDataCaptor.capture() );

    doAnswer( invocationOnMock ->
      Optional.ofNullable( inputDataCaptor.getValue().join() ) )
      .when( fileOutputSubscriber ).getDatasetInput();
  }

  @Test
  public void testDateTimeInFilename() {
    TextFileOutputMeta outputMeta = MetaHelper.getTypedStepMeta( stepMeta, TextFileOutputMeta.class );
    outputMeta.setTimeInFilename( true );
    outputMeta.setDateInFilename( true );
    // This is new and the only way to tell if we are writing out FIXED file formats.
    outputMeta.setSeparator( "" );
    new TextFileOutputMetaDelegatorForTesting( outputMeta ).initForTesting();

    URI uri = fileOutputSparkOp.getUri();
    String[] parts = uri.getPath().split( "_" );
    DateTimeFormatter formatter = DateTimeFormatter.ofPattern( "yyyMMddHHmmss" );

    assertTrue( parts.length >= 2 );
    int dateIndex = parts.length - 2;
    int timeIndex = parts.length - 1;
    // NOTE: if parsing fails, DateTimeParseException is thrown
    LocalDateTime.parse( parts[ dateIndex ] + parts[ timeIndex ], formatter );
  }

  @Test
  public void testLocalFileSchemeHandling() {
    testScheme( "file:///somepath", localFileSaveAction, sparkSaveAction );
  }

  @Test
  public void noSchemeSpecifiedDefaultsToHdfs() {
    // Should default to spark hdfs protocol it is Hadoop step see https://jira.pentaho.com/browse/BACKLOG-22167
    // hdfs is a sparkSaveAction
    testScheme( "/some/path", sparkSaveAction, localFileSaveAction );
  }

  @Test
  public void testHdfsSchemeHandling() {
    testScheme( "hdfs://somepath/with spaces/dir", sparkSaveAction, localFileSaveAction );
  }

  @Test
  public void testSchemeHandlingWithVariableInPath() {
    transMeta.setVariable( "myvar", "hdfs://some/path" );
    testScheme( "${myvar}", sparkSaveAction, localFileSaveAction );
  }

  @Test
  public void testFactory() {
    SparkOperationFactory factory = FileOutputSparkOperation.factory();
    ConfigurableFunction configurableFunction = factory.getFunction( FileOutputContentFunction.class.getName() );
    assertEquals( FileOutputContentFunction.class.getName(), configurableFunction.getClass().getName() );
  }

  @Test
  public void testLogicalOperation() {
    FileOutputSparkOperation fileOutOp =
      new FileOutputSparkOperation( operation, stepMeta, javaSparkContext, executionContext,
        null );
    assertEquals( fileOutOp.getLogicalOperation().get(), operation );
  }

  @Test
  public void testInvalidUrlPah() {
    //Dealing with spaces in the file path
    TextFileOutputMeta outputMeta = MetaHelper.getTypedStepMeta( stepMeta, TextFileOutputMeta.class );
    outputMeta.setFileName( "/user/devuser/directory with spaces/filename.txt" );
    URI uri = fileOutputSparkOp.getUri();
    // Should default to spark hdfs schema it is Hadoop step see https://jira.pentaho.com/browse/BACKLOG-22167
    assertEquals( "hdfs:/user/devuser/directory%20with%20spaces/filename.txt", uri.toString() );

    outputMeta.setFileName( "hdfs://machine:9000/devuser/directoryNoSpaces/filename.txt" );
    uri = fileOutputSparkOp.getUri();
    assertEquals( "hdfs://machine:9000/devuser/directoryNoSpaces/filename.txt", uri.toString() );

    outputMeta.setFileName( "hdfs://machine:9000/devuser/directory with spaces/filename with spaces.txt" );
    uri = fileOutputSparkOp.getUri();
    assertEquals( "hdfs://machine:9000/devuser/directory%20with%20spaces/filename%20with%20spaces.txt",
      uri.toString() );

    //BACKLOG-19615 double slashes
    outputMeta.setFileName( "hdfs://machine:9000//devuser/directoryNoSpaces/filename.txt" );
    uri = fileOutputSparkOp.getUri();
    assertEquals( "hdfs://machine:9000/devuser/directoryNoSpaces/filename.txt", uri.toString() );

    outputMeta.setFileName( "hdfs://machine:9000//devuser/directory with spaces/filename.txt" );
    uri = fileOutputSparkOp.getUri();
    assertEquals( "hdfs://machine:9000/devuser/directory%20with%20spaces/filename.txt", uri.toString() );

    outputMeta.setFileName( "hdfs://machine:9000//devuser/directory with spaces/filename with spaces.txt" );
    uri = fileOutputSparkOp.getUri();
    assertEquals( "hdfs://machine:9000/devuser/directory%20with%20spaces/filename%20with%20spaces.txt",
      uri.toString() );
  }

  public void testScheme( String path, Consumer<Dataset<Row>> expected, Consumer<Dataset<Row>> notExpected ) {
    Map<String, Consumer<Dataset<Row>>> testActionMap = ImmutableMap.of(
      "file", localFileSaveAction,
      "hdfs", sparkSaveAction );
    when( operation.getId() ).thenReturn( "FileOut" );
    TextFileOutputMeta textFileMeta = MetaHelper.getTypedStepMeta( stepMeta, TextFileOutputMeta.class );
    textFileMeta.setFileName( path );

    FileOutputSparkOperation fileOutOp =
      new FileOutputSparkOperation( operation, stepMeta, javaSparkContext, executionContext,
        testActionMap );
    fileOutOp.apply( fileOutputSubscriber );
    verify( expected ).accept( any() );
    verify( notExpected, never() ).accept( any() );
  }
}
