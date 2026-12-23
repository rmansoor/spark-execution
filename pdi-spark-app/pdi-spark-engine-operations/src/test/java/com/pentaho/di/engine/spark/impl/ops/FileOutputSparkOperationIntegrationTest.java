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
import com.google.common.collect.ImmutableSet;
import com.google.common.io.Resources;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.listeners.LoggingToAccumAdapter;
import com.pentaho.di.engine.spark.impl.listeners.OperationEventListener;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.trans.steps.textfileoutput.TextFileOutputMetaDelegatorForTesting;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoder;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.core.exception.KettleStepException;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.textfileoutput.TextFileOutputMeta;

import javax.ws.rs.core.UriBuilder;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.URI;
import java.sql.Date;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.TimeZone;
import java.util.concurrent.CompletableFuture;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

// TODO move to integration test folder
@RunWith( MockitoJUnitRunner.class )
public class FileOutputSparkOperationIntegrationTest extends BaseSparkTest {
  @Rule public TemporaryFolder temporaryFolderLocal = new TemporaryFolder();
  @Rule public TemporaryFolder temporaryFolderHdfs = new TemporaryFolder();
  FileOutputSparkOperation fileOutputSparkOp;
  @Mock Subscriber fileInputSubscriber;
  @Mock Subscriber fileOutputSubscriber;
  @Captor ArgumentCaptor<CompletableFuture<Dataset<Row>>> inputDataCaptor;
  @Mock SparkEngineContext executionContext;
  StepMeta stepMeta;
  TransMeta transMeta;
  String prefixOutputFilename = "outputStepName";
  private String destinationLocalOutput;

  // hdfs cluster
  private static final String CLUSTER_1 = "cluster1";
  private static final String INPUT_DIR = "testing/sparkexec/input";
  private static final String OUTPUT_DIR = "testing/sparkexec/output";
  private File miniDFSClusterTestDataPath;
  private Configuration conf;
  private MiniDFSCluster miniDFSCluster;
  private FileSystem clusterFs;

  @Before
  @Override
  public void before() throws Exception {
    super.before();

    setupMiniCluster();

    transMeta = getTransMeta( "FileInOut.ktr" );
    MetricsAccumulator metricsAccumulator = new MetricsAccumulator( javaSparkContext, "FileOut" );

    // Set paths via variables
    File input = temporaryFolderLocal.newFile( "inputStepName.csv" );
    Resources.copy( this.getClass().getClassLoader().getResource( "gdpSmall.csv" ), new FileOutputStream( input ) );
    File output = temporaryFolderLocal.newFile( prefixOutputFilename );

    destinationLocalOutput = output.getAbsolutePath();
    //remove the file
    output.delete();

    stepMeta = Objects.requireNonNull( transMeta.findStep( "FileOut" ) );

    Transformation transformation =
      (Transformation) TransMetaConverter.convert( transMeta );

    //replace windows Path Separator
    transMeta.setVariable( "input_file", input.getAbsolutePath() );
    transMeta.setVariable( "output_file", getHdfsFileOutput().toString() );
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

    when( fileInputSubscriber.getExpectedOutputs() ).thenReturn( ImmutableSet.of( fileInputSparkOp ) );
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

    when( pluginRegistry.getOperationFactoryByStepId( "TextFileInput" ) )
      .thenReturn( FileInputSparkOperation.factory() );
    when( pluginRegistry.getOperationFactoryByStepId( "TextFileOutput" ) )
      .thenReturn( FileOutputSparkOperation.factory() );
  }

  URI getHdfsFileOutput() {
    return UriBuilder.fromUri( miniDFSCluster.getURI() )
      .path( OUTPUT_DIR )
      .path( prefixOutputFilename )
      .build();
  }

  /**
   * Convert windows path to unix path by replacing \ with /
   *
   * @param path
   * @return
   */
  String cleanPath( String path ) {
    return path.replace( '\\', '/' );
  }

  URI getLocalFileOutputPreApply() {
    return UriBuilder.fromUri( new File( destinationLocalOutput ).toURI() )
      .scheme( "file" )
      .build();
  }

  URI getLocalFileOutputPostApply() {
    return UriBuilder.fromUri( new File( destinationLocalOutput + ".csv" ).toURI() )
      .scheme( "file" )
      .build();
  }

  /**
   * MiniDFSCluster provides a lightweight, in-process emulation of a Hadoop Distributed File System (HDFS)
   * Sets up hdfs namenode on localhost with random port. Other services are available but not started by default.
   * The underlying file system is local file system which will be cleaned up after tests.
   * As always CRUD operations are available via FileSystem API and access via hdfs://localhost:port/
   */
  void setupMiniCluster() throws IOException {
    // using spring temporary folder rule to create temp folder for mini cluster, it should be cleaned up after tests
    miniDFSClusterTestDataPath = temporaryFolderHdfs.newFolder( getClass().getSimpleName(), "miniclusters" );

    System.clearProperty( MiniDFSCluster.PROP_TEST_BUILD_DATA );
    conf = new HdfsConfiguration();
    /**
     * NOTE WINDOWS only : Adjust this path to point to your local hadoop-winutils (or winutils) folder
     * conf.set( "hadoop.home.dir", "C:\\files\\app\\hadoop-winutils-300" );
     * System.setProperty( "hadoop.home.dir", "C:\\files\\app\\hadoop-winutils-300" );
     */
    File testDataCluster1 = new File( miniDFSClusterTestDataPath, CLUSTER_1 );
    String c1Path = testDataCluster1.getAbsolutePath();
    conf.set( MiniDFSCluster.HDFS_MINIDFS_BASEDIR, c1Path );
    miniDFSCluster = new MiniDFSCluster.Builder( conf ).build();
    miniDFSCluster.waitClusterUp();
    clusterFs = FileSystem.get( conf );
    clusterFs.mkdirs( new Path( INPUT_DIR ) );
    clusterFs.mkdirs( new Path( OUTPUT_DIR ) );
  }

  @After
  public void tearDown() throws IOException {
    if ( clusterFs != null ) {
      clusterFs.close();
    }
    if ( miniDFSCluster != null ) {
      miniDFSCluster.shutdown();
    }
  }

  @Test
  public void testFileOutLocally() {
    transMeta.setVariable( "output_file", cleanPath( getLocalFileOutputPreApply().toString() ) );
    fileOutputSparkOp.apply( fileOutputSubscriber );

    Dataset<String> output = sparkSession.read().textFile( cleanPath( getLocalFileOutputPostApply().toString() ) );

    // 99 input lines, no header. Before CWDI-346 the end-of-stream marker was written as an extra empty line (100).
    assertEquals( 99L, output.count() );
    assertEquals( 0L, output.collectAsList().stream().filter( row -> row.replace( ",", "" ).isBlank() ).count() );

    long caribbean = output.collectAsList().stream().filter( row -> row.contains( "Caribbean small states" ) ).count();
    assertEquals( 52L, caribbean );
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

    fileOutputSparkOp.apply( fileOutputSubscriber );
    Dataset<String> output = sparkSession.read().textFile( uri.toString() );

    assertEquals( 99L, output.count() );

    long lineCount = output.collectAsList().stream().filter( row -> row.contains( "foo" ) ).count();
    assertEquals( 0L, lineCount );
  }

  @Override
  public List<Row> getTestRows() {
    try {
      return ImmutableList.<Row>builder()
        .add( new KettleRow( transMeta.getStepFields( stepMeta ), new Object[] { "foo", "blah", 123L, 1.1 } ) )
        .add( new KettleRow( transMeta.getStepFields( stepMeta ), new Object[] { "bar", "blah", 321L, 1.2 } ) )
        .build();
    } catch ( KettleStepException e ) {
      throw new RuntimeException( e );
    }
  }

  @Test
  public void testFileOut() throws KettlePluginException {
    // this will make the operation look for the plugin and fail
    when( pluginRegistry.getOperationFactoryByStepId( "TextFileOutput" ) ).thenReturn( null );

    // Clear separator so we write out fixed file when using binary value data.
    transMeta.setVariable( "separator", "" );

    LoggingToAccumAdapter loggingToAccumAdapter = new LoggingToAccumAdapter();
    OperationEventListener operationEventListener =
      new OperationEventListener( javaSparkContext, fileOutputSubscriber, fileOutputSparkOp,
        new MetricsAccumulator( javaSparkContext, "FileOut" ), loggingToAccumAdapter );
    javaSparkContext.sc().addSparkListener( operationEventListener );
    fileOutputSparkOp.saveDefaultAction(
      this.sparkSession.createDataset(
        javaSparkContext.parallelize( getTestRows() ).rdd(),
        Encoders.javaSerialization( Row.class )
      )
    );

    // Wait for the async error to be captured
    // Spark executes the job asynchronously on separate threads/executors,

    Awaitility.await()
      .atMost( Duration.ofSeconds( 5 ) )
      .pollInterval( Duration.ofMillis( 500 ) )
      .until( () -> operationEventListener.getThrowable() != null );

    assertNotNull( operationEventListener.getThrowable() );
    assertNotNull( operationEventListener.getThrowable().getCause() );
    assertEquals( org.pentaho.di.core.exception.KettlePluginException.class,
      operationEventListener.getThrowable().getCause().getClass() );
    assertTrue(
      operationEventListener.getThrowable().getCause().getMessage().contains( "TextFileOutput not found" ) );
  }

  @Test
  public void enclosure() {
    // Change separator from ',' to ';'
    transMeta.setVariable( "separator", ";" );

    StructField[] writeFields = new StructField[] {
      DataTypes.createStructField( "Country_Name", DataTypes.StringType, false ),
      DataTypes.createStructField( "Country_Code", DataTypes.StringType, false ),
      DataTypes.createStructField( "Year", DataTypes.LongType, false ),
      DataTypes.createStructField( "Value", DataTypes.DoubleType, false ),
      DataTypes.createStructField( "Date", DataTypes.DateType, false )
    };

    StructField[] readFields = writeFields.clone();
    readFields[ 4 ] = DataTypes.createStructField( "Date", DataTypes.StringType, false );

    StructType writeSchema = DataTypes.createStructType( writeFields );
    StructType readSchema = DataTypes.createStructType( readFields );

    Encoder<Row> encoder = Encoders.row( writeSchema );

    Object[] objs1 = { "United States", "USA", 2000L, 12.345, new Date( System.currentTimeMillis() ) };
    Row r1 = new KettleRow( writeSchema, objs1 );
    Object[] objs2 = { "Portugal", "PORT", 3000L, 54.321, new Date( System.currentTimeMillis() ) };
    Row r2 = new KettleRow( writeSchema, objs2 );
    Object[] objs3 = { "Belarus", "BEL", 4000L, 1111.1, new Date( System.currentTimeMillis() ) };
    Row r3 = new KettleRow( writeSchema, objs3 );
    List<Row> rowList = List.of( r1, r2, r3 );
    Dataset<Row> ds = sparkSession.createDataset( rowList, encoder );
    when( fileInputSubscriber.getDatasetInput() ).thenReturn( Optional.of( ds ) );
    fileOutputSparkOp.apply( fileInputSubscriber );

    Dataset<Row> output = sparkSession.read()
      .format( "csv" )
      .option( "sep", ";" )
      .schema( readSchema )
      .load( getHdfsFileOutput().toString() );

    Row row = output.collectAsList().get( 0 );

    assertEquals( 3, output.count() );
    assertEquals( "United States", row.getString( 0 ) );
    assertEquals( "USA", row.getString( 1 ) );
    // The following should be strings until kettle converts them to kettle types.
    assertEquals( 2000L, row.getLong( 2 ) );
    assertEquals( 12.345, row.get( 3 ) );
    //Date should come back in MM-dd-yy
    String regex = "^[0-9]{2}\\-[0-9]{2}\\-[0-9]{2}";
    assertTrue( row.getString( 4 ).matches( regex ) );
  }

  @Test
  public void substititueEnvironmentVariables() throws ParseException {
    // Change separator from ',' to ';'
    transMeta.setVariable( "separator", ";" );
    ( (TextFileOutputMeta) transMeta.getStep( 1 ).getStepMetaInterface() ).setEnclosureForced( true );

    StructType schema = DataTypes.createStructType(
      new StructField[] {
        DataTypes.createStructField( "Country_Name", DataTypes.StringType, false ),
        DataTypes.createStructField( "Country_Code", DataTypes.StringType, false ),
        DataTypes.createStructField( "Year", DataTypes.LongType, false ),
        DataTypes.createStructField( "Value", DataTypes.DoubleType, false ),
        DataTypes.createStructField( "Date", DataTypes.DateType, false )
      }
    );

    Encoder<Row> encoder = Encoders.row( schema );

    SimpleDateFormat isoFormat = new SimpleDateFormat( "yyyy-MM-dd'T'HH:mm:ss" );
    isoFormat.setTimeZone( TimeZone.getTimeZone( "UTC" ) );
    Date stubDate = new Date( isoFormat.parse( "2012-12-12T09:01:02" ).getTime() );

    Object[] objs1 = { "United States", "USA", 2000L, 12.345, stubDate };
    Row r1 = new KettleRow( schema, objs1 );
    Object[] objs2 = { "Portugal", "PORT", 3000L, 54.321, stubDate };
    Row r2 = new KettleRow( schema, objs2 );
    Object[] objs3 = { "Belarus", "BEL", 4000L, 1111.1, stubDate };
    Row r3 = new KettleRow( schema, objs3 );
    List<Row> rowList = List.of( r1, r2, r3 );
    Dataset<Row> ds = sparkSession.createDataset( rowList, encoder );
    when( fileInputSubscriber.getDatasetInput() ).thenReturn( Optional.of( ds ) );

    fileOutputSparkOp.apply( fileInputSubscriber );

    Dataset<Row> output = sparkSession.read().format( "text" ).load( getHdfsFileOutput().toString() );

    assertEquals( 3, output.count() );
    assertEquals( "\"United States\";\"USA\";\"2000\";\"12.345\";\"12-12-12\"",
      output.collectAsList().get( 0 ).mkString() );
  }
}
