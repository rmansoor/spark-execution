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

import com.pentaho.di.engine.spark.annotations.DataFrameWriterTunable;
import com.pentaho.di.engine.spark.annotations.SparkTuningSetting;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.test.PdiSparkEngineOpsTestUtil;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.SparkTuningInjector;
import org.apache.spark.sql.DataFrameWriter;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertNull;
import static junit.framework.TestCase.assertTrue;
import static org.junit.Assert.assertNotNull;


@RunWith( MockitoJUnitRunner.class )
public class DataFrameWriterTunerTest {

  @Rule
  public TemporaryFolder tmpOutDir = new TemporaryFolder();
  // to test DataFrameWriterTunable annotation and related parameteres
  SparkOperation tunableSparkOperation = null;
  StepMeta tunableStepMeta = null;
  TestDataFrameWriterSparkOperation dfwSparkOperation;
  SparkSession sparkSession;

  @Before
  public void setup() {
    dfwSparkOperation = new TestDataFrameWriterSparkOperation();
    sparkSession = PdiSparkEngineOpsTestUtil.configureWithDefaults( SparkSession.builder() )
        .appName( this.getClass().getSimpleName() )
      .getOrCreate();
  }

  @After
  public void cleanup() throws IOException {
    PdiSparkEngineOpsTestUtil.close( sparkSession, null );
    sparkSession = null;
  }

  @Test
  public void testDefaultDataFrameWriterImplementation() {
    // check if a (mostly) default implementation (no overrides except logging) works.
    // We expect it to work, but with no tuning params applied to DataFrameWriter object
    DefaultDataFrameWriterSparkOperation defaultDFW = new DefaultDataFrameWriterSparkOperation();

    defaultDFW.applyWriterTuning( createEmptyDataFrameWriter() );

    assertEquals( 0, defaultDFW.numMessages );
    assertNull( defaultDFW.getWriterRepartitionColumns() );
    assertNull( defaultDFW.getWriterBucketingColumns() );
    assertNull( defaultDFW.getWriterBucketingNumber() );
    assertNull( defaultDFW.getWriterSortColumns() );
  }

  @Test
  public void testPartitionByColumns() {
    dfwSparkOperation.writerRepartitionColumns = "aa,bb,cc";
    DataFrameWriter dfw = createEmptyDataFrameWriter();

    // check if error is returned
    dfwSparkOperation.applyWriterTuning( dfw );

    assertTrue( dfwSparkOperation.logMessages.size() >= 1 );
    assertTrue( dfwSparkOperation.logMessages.size() >= 1 );
    assertTrue( dfwSparkOperation.logMessages.contains(
      TestDataFrameWriterSparkOperation.LogMessage.WRITER_REPARTITION_COLUMNS_PARAM_SET.toString() ) );
    assertTrue( dfwSparkOperation.logParams.contains( "aa,bb,cc" ) );
  }

  @Test
  public void testPartitionByColumnsWithCSVFile() throws IOException {
    File folder = tmpOutDir.newFolder( "AELTuningPartitionByColumnTest" );
    DataFrameWriter dfw = createSampleDataFrameWriter();

    dfwSparkOperation.writerRepartitionColumns = "key";
    dfwSparkOperation.applyWriterTuning( dfw );

    File csvPath = new File( folder.getAbsolutePath() + File.separator + "testdir.csv" );
    dfw.csv( csvPath.getAbsolutePath() ); // saves using partition by column

    // check if we have the partitioningByColumn directory structure correct (one dir per partition we defined)
    List<String> resultingFiles = Arrays.asList( csvPath.listFiles( File::isDirectory ) ).stream()
      .map( File::getName )
      .collect( Collectors.toList() );
    assertEquals( 2, resultingFiles.size() );
    assertTrue( resultingFiles.contains( "key=1" ) );
    assertTrue( resultingFiles.contains( "key=2" ) );
  }

  @SuppressWarnings( "checkstyle:ParenPad" ) @Test
  public void testBucketing() {
    dfwSparkOperation.writerBucketingColumns = "aa,bb,cc";
    dfwSparkOperation.writerBucketingNumber = 3;
    DataFrameWriter dfw = createEmptyDataFrameWriter();

    dfwSparkOperation.applyWriterTuning( dfw );

    assertTrue( dfwSparkOperation.logMessages.size() >= 2 );
    assertTrue( dfwSparkOperation.logMessages.size() >= 2 );
    assertEquals( TestDataFrameWriterSparkOperation.LogMessage.WRITER_BUCKETING_COLUMNS_PARAM_SET.toString(),
      dfwSparkOperation.logMessages.get( 0 ) );
    assertEquals( "aa,bb,cc", dfwSparkOperation.logParams.get( 0 ) );
    assertEquals( TestDataFrameWriterSparkOperation.LogMessage.WRITER_BUCKETING_NUMBER_PARAM_SET.toString(),
      dfwSparkOperation.logMessages.get( 1 ) );
    assertEquals( "3", dfwSparkOperation.logParams.get( 1 ) );

    // Not testing if dwf.bucketBy() is being called since DataFrameWriter is a final object and cannot be mocked.
    // Also, bucketBy and sortBy does not work with files, so we cannot save to a file and inspect it
  }

  @Test
  public void testBucketingIncompleteParamsNoNumber() {
    // in this test we have writerBucketingColumns, but not writerBucketingNumber
    dfwSparkOperation.writerBucketingColumns = "aa,bb,cc";
    DataFrameWriter dfw = createEmptyDataFrameWriter();

    dfwSparkOperation.applyWriterTuning( dfw );
    assertEquals( 0, dfwSparkOperation.logMessages.size() );
    assertEquals( 0, dfwSparkOperation.logMessages.size() );
  }

  @Test
  public void testBucketingIncompleteParamsNoColumns() {
    // in this test we have writerBucketingNumber, but not writerBucketingColumns
    dfwSparkOperation.writerBucketingNumber = 3;
    DataFrameWriter dfw = createEmptyDataFrameWriter();

    dfwSparkOperation.applyWriterTuning( dfw );
    assertEquals( 0, dfwSparkOperation.logMessages.size() );
    assertEquals( 0, dfwSparkOperation.logMessages.size() );
  }

  @Test
  public void testSorting() {
    // test sorting
    dfwSparkOperation.writerBucketingColumns = "aa,bb";
    dfwSparkOperation.writerBucketingNumber = 3;
    dfwSparkOperation.writerSortColumns = "aa";
    DataFrameWriter dfw = createEmptyDataFrameWriter();

    dfwSparkOperation.applyWriterTuning( dfw );

    assertTrue( dfwSparkOperation.logMessages.size() >= 3 );
    assertTrue( dfwSparkOperation.logMessages.size() >= 3 );

    assertTrue( dfwSparkOperation.logMessages.contains(
      TestDataFrameWriterSparkOperation.LogMessage.WRITER_BUCKETING_COLUMNS_PARAM_SET.toString() ) );
    assertTrue( dfwSparkOperation.logMessages.contains(
      TestDataFrameWriterSparkOperation.LogMessage.WRITER_BUCKETING_NUMBER_PARAM_SET.toString() ) );
    assertTrue( dfwSparkOperation.logMessages.contains(
      TestDataFrameWriterSparkOperation.LogMessage.WRITER_SORT_COLUMNS_PARAM_SET.toString() ) );

    assertTrue( dfwSparkOperation.logParams.contains( "aa,bb" ) );
    assertTrue( dfwSparkOperation.logParams.contains( "3" ) );
    assertTrue( dfwSparkOperation.logParams.contains( "aa" ) );

    // Not testing if dwf.bucketBy() or dfw.sortBy() are being called since DataFrameWriter is a final object and
    // cannot be mocked. Also, bucketBy and sortBy does not work with orc/avro/parquet/csv files directly (they
    // will need a hive metastore), so we cannot save to a file for inspection
  }

  @Test
  public void testSortingIncompleteParams() {
    // test sorting
    dfwSparkOperation.writerBucketingNumber = 3;
    dfwSparkOperation.writerSortColumns = "aa";
    DataFrameWriter dfw = createEmptyDataFrameWriter();

    dfwSparkOperation.applyWriterTuning( dfw );

    assertEquals( 0, dfwSparkOperation.logMessages.size() );
    assertEquals( 0, dfwSparkOperation.logMessages.size() );
  }

  public DataFrameWriter createEmptyDataFrameWriter() {
    return sparkSession.emptyDataFrame().write();
  }

  private DataFrameWriter createSampleDataFrameWriter() {
    StructField[] structFields = new StructField[] {
      new StructField( "key", DataTypes.IntegerType, true, Metadata.empty() ),
      new StructField( "val", DataTypes.StringType, true, Metadata.empty() )
    };

    StructType structType = new StructType( structFields );

    List<Row> rows = new ArrayList<>();
    rows.add( RowFactory.create( 1, "1-1" ) );
    rows.add( RowFactory.create( 2, "2-1" ) );
    rows.add( RowFactory.create( 1, "1-2" ) );
    rows.add( RowFactory.create( 2, "2-2" ) );
    rows.add( RowFactory.create( 1, "1-3" ) );
    rows.add( RowFactory.create( 2, "2-3" ) );

    return sparkSession.createDataFrame( rows, structType ).write();
  }


  // helper methods

  @Test
  public void testAnnotationPresent() throws Exception {

    configureData();
    tunableSparkOperation.getClass().isAnnotationPresent( DataFrameWriterTunable.class );
  }

  @Test
  public void testWriterSparkParameters() throws Exception {

    configureData();

    Map<String, String> params = tunableStepMeta.getAttributes( "sparkTuningParameters" );
    assertNotNull( params );
    assertNotNull( params.get( "write.partitionBy.columns" ) );
  }


  // DataFrameWriterTunable annotation specific tests and related parameters

  @Test
  public void testParametersInOperation() throws Exception {

    configureData();

    assertNotNull( tunableStepMeta );
    assertNotNull( tunableSparkOperation );

    SparkTuningInjector injector = new SparkTuningInjector( tunableSparkOperation, tunableStepMeta );
    SparkOperation underTest = injector.injectTuningSettings();
    assertNotNull( ( (DataFrameWriterTunableOperation) underTest ).getWriterRepartitionColumns() );
  }

  private void configureData() throws Exception {

    KettleEnvironment.init();

    TransMeta transMeta = new TransMeta( getClass().getClassLoader().getResource( "WriterTuning.ktr" ).getFile() );
    Transformation trans = TransMetaConverter.convert( transMeta );
    List<Operation> ops = trans.getOperations();

    for ( int i = 0; i < ops.size(); i++ ) {
      Operation op = ops.get( i );
      StepMeta sm = transMeta.getStep( i );

      if ( sm.getAttributes( "sparkTuningParameters" ) != null ) {
        tunableStepMeta = sm;
        tunableSparkOperation = new DataFrameWriterTunableOperation( op );
      }
    }
  }

  // stub implementing class of DataFrameWriterTuner
  class TestDataFrameWriterSparkOperation implements DataFrameWriterTuner {

    List<String> logMessages = new ArrayList<>();
    List<String> logParams = new ArrayList<>();


    // test setting parameters
    String writerRepartitionColumns = null;
    String writerBucketingColumns = null;
    Integer writerBucketingNumber = null;
    String writerSortColumns = null;

    public TestDataFrameWriterSparkOperation() {
    }

    @Override
    public void logTuningMessage( String message, Object... params ) {
      this.logMessages.add( message );
      this.logParams.add( params[ 0 ].toString() );
    }

    @Override
    public Integer getWriterBucketingNumber() {
      return writerBucketingNumber;
    }

    @Override
    public String getWriterBucketingColumns() {
      return writerBucketingColumns;
    }

    @Override
    public String getWriterRepartitionColumns() {
      return writerRepartitionColumns;
    }

    @Override
    public String getWriterSortColumns() {
      return writerSortColumns;
    }
  }

  class DefaultDataFrameWriterSparkOperation implements DataFrameWriterTuner {

    int numMessages = 0;

    public DefaultDataFrameWriterSparkOperation() {
    }

    @Override
    public void logTuningMessage( String message, Object... params ) {
      this.numMessages++;
    }
  }

  @DataFrameWriterTunable
  public class DataFrameWriterTunableOperation extends BaseSparkOperation {

    @SparkTuningSetting( key = "write.partitionBy.columns", type = String.class )
    String writerRepartitionColumns;

    DataFrameWriterTunableOperation( Operation operation ) {
      super( operation );
    }

    @Override
    public void apply( Subscriber subscriber ) {

    }

    String getWriterRepartitionColumns() {
      return writerRepartitionColumns;
    }
  }
}
