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

import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.ops.util.SparkTuner;
import com.pentaho.di.engine.spark.impl.ops.util.TableOutputActionImpl;
import com.pentaho.di.engine.spark.util.SparkTuningInjector;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoder;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.h2.Driver;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.pentaho.di.core.database.DatabaseMeta;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasSize;
import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class JdbcTunableTest extends BaseSparkTest {

  private static final int SIZE = 100;
  @Rule
  public TemporaryFolder tempFolder = new TemporaryFolder();
  private TransMeta transMeta;
  @Captor
  private ArgumentCaptor<Dataset<Row>> captor;

  @Before
  public void before() throws Exception {
    super.before();

    when( pluginRegistry.getOperationFactoryByStepId( "TableInput" ) )
      .thenReturn( TableInputSparkOperation.factory() );

    File targetFolder =
      new File( this.getClass().getProtectionDomain().getCodeSource().getLocation().getFile() ).getParentFile();
    String dbFile = targetFolder + "/testdb/db_" + UUID.randomUUID().toString();

    transMeta = getTransMeta( "newTableInputSparkOperationTest.ktr" );
    transMeta.setVariable( "JDBC_FILE", dbFile );

    DatabaseMeta database = transMeta.getDatabases().get( 0 );


    Dataset<Row> ds = createDataset();
    String url = transMeta.environmentSubstitute( database.getURL() );
    String tablename = "mydata";
    Properties properties = new Properties();
    properties.put( TableOutputActionImpl.USER_PROPERTY, "PENTAHO_ADMIN" );
    properties.put( TableOutputActionImpl.PWD_PROPERTY, "PASSWORD" );
    properties.put( TableOutputActionImpl.DRIVER_PROPERTY, Driver.class.getCanonicalName() );

    ds.write().jdbc( url, tablename, properties );
  }

  @Test
  public void testParitions1() throws Throwable {

    testPartitions( 1 );
  }

  @Test
  public void testPartitions3() throws Throwable {
    testPartitions( 3 );
  }

  @Test
  public void testPartitions6() throws Throwable {
    testPartitions( 6 );
  }

  private void testPartitions( int numPartitions ) throws Exception {
    String stepId = "Table Input";

    // Inject Custom Partition Properties
    transMeta.findStep( stepId ).getAttributesMap().get( SparkTuner.SPARK_PROPERTIES_LABEL )
      .put( "read.jdbc.numPartitions", "" + numPartitions );

    TableInputSparkOperation operation = createOperation( transMeta, stepId, TableInputSparkOperation.factory() );

    StepMeta stepMeta = transMeta.findStep( stepId ).getStepMetaInterface().getParentStepMeta();

    SparkTuningInjector injector = new SparkTuningInjector( operation, stepMeta );
    SparkOperation tunedOperation = injector.injectTuningSettings();

    tunedOperation.apply( subscriber );

    verify( subscriber, times( 1 ) ).setDatasetOutput( captor.capture() );

    Dataset<Row> resultDs = captor.getValue();

    assertThat( resultDs.collectAsList(), hasSize( SIZE ) );

    // Assert Dataset output
    // TODO Bug in TableInput StructType Conversion
    //assertThat(resultDs.collectAsList(), contains(createDataset().collectAsList()));

    assertEquals( resultDs.queryExecution().toRdd().getNumPartitions(), numPartitions );
  }

  private Dataset<Row> createDataset() {
    List<StructField> fields = new ArrayList<>();
    fields.add( DataTypes.createStructField( "key", DataTypes.StringType, false ) );
    fields.add( DataTypes.createStructField( "value", DataTypes.StringType, false ) );
    fields.add( DataTypes.createStructField( "myInt", DataTypes.IntegerType, false ) );
    // TODO: this is a hack to get around a change in the h2 DB used in this test.
    // H2 reports the precision of a double to be 53 *binary* digits, which exceeds the Spark max of 38.
    // In reality, the H2 double is 17 decimal digits.
    // Longer-term goal is to replace h2 with some other DB. At that time, make this a double again
    fields.add( DataTypes.createStructField( "myDouble", DataTypes.FloatType, false ) );
    StructType schema = DataTypes.createStructType( fields );
    Encoder<Row> encoder = Encoders.row( schema );

    List<Row> rows = new ArrayList<>();
    for ( int i = 1; i <= SIZE; i++ ) {
      // change 12f to 12d when above TODO is resolved
      rows.add( RowFactory.create( "k1", "v1", i, 12f ) );
    }

    return sparkSession.createDataset( rows, encoder );
  }

}
