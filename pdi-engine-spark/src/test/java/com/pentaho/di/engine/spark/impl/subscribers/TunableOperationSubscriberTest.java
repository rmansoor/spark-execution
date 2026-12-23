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

package com.pentaho.di.engine.spark.impl.subscribers;

import com.google.common.collect.ImmutableMap;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.impl.execution.OperationDependency;
import com.pentaho.di.engine.spark.impl.subscribers.util.StubSparkOperation;
import com.pentaho.di.engine.spark.impl.subscribers.util.StubTunableOperation;
import com.pentaho.di.engine.spark.test.PdiSparkEngineTestUtil;
import com.pentaho.di.engine.spark.util.OperationSubjects;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.storage.StorageLevel;
import org.apache.spark.util.AccumulatorV2;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.engine.api.model.Operation;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class TunableOperationSubscriberTest {
  @Mock
  Operation operation;

  @Mock
  Operation operation2;

  SparkOperation sparkOperation;
  SparkOperation inputSparkOperation;

  Map<SparkOperation, Dataset<Row>> inputs = new HashMap<>();
  ImmutableMap<SparkOperation, OperationDependency> targets =
    new ImmutableMap.Builder<SparkOperation, OperationDependency>().build();
  Map<String, AccumulatorV2> accumulators = new HashMap<>();
  OperationSubjects subjects = new OperationSubjects( null, null, null, null, null );

  TunableOperationSubscriber tunableSubscriber;

  SparkSession sparkSession;

  @Before
  public void setup() {
    when( operation.getId() ).thenReturn( "something" );
    sparkSession = PdiSparkEngineTestUtil.configureWithDefaults( SparkSession.builder() )
        .appName( this.getClass().getSimpleName() )
      .getOrCreate();
    inputSparkOperation = new StubSparkOperation( operation );
    inputs.put( inputSparkOperation, getStubDataset() );
  }

  @After
  public void tearDown() throws IOException {
    PdiSparkEngineTestUtil.close( sparkSession, null );
    sparkSession = null;
  }

  @Test public void checkPlainCaching() {
    sparkOperation = new StubTunableOperation( operation );
    ( (BaseSparkOperation) sparkOperation ).setCacheBefore( true );

    tunableSubscriber = new TunableOperationSubscriber( inputs,
      targets,
      null,
      sparkOperation,
      accumulators,
      subjects,
      null );

    Dataset<Row> inputDataset = inputs.get( inputSparkOperation );
    assertNotNull( inputDataset );
    assertEquals( 10, inputDataset.queryExecution().toRdd().getNumPartitions() );

    Dataset<Row> underTest = tunableSubscriber.getDatasetInput().orElseGet( null );

    assertNotNull( underTest );
    assertTrue( underTest.storageLevel().useMemory() );
  }

  @Test public void testRepartionWithCaching() {
    sparkOperation = new StubTunableOperation( operation );
    ( (BaseSparkOperation) sparkOperation ).setCacheBefore( true );
    ( (BaseSparkOperation) sparkOperation ).setNumPartitions( 99 );

    tunableSubscriber = new TunableOperationSubscriber( inputs,
      targets,
      null,
      sparkOperation,
      accumulators,
      subjects,
      null );

    Dataset<Row> inputDataset = inputs.get( inputSparkOperation );
    assertNotNull( inputDataset );
    assertEquals( 10, inputDataset.queryExecution().toRdd().getNumPartitions() );

    Dataset<Row> underTest = tunableSubscriber.getDatasetInput().orElseGet( null );

    assertNotNull( underTest );
    assertEquals( 99, underTest.queryExecution().toRdd().getNumPartitions() );
    assertTrue( underTest.storageLevel().useMemory() );
  }

  @Test public void testRepartionWithPersistence() {
    sparkOperation = new StubTunableOperation( operation );
    ( (BaseSparkOperation) sparkOperation ).setNumPartitions( 99 );
    ( (BaseSparkOperation) sparkOperation ).setPersistTypeBefore( StorageLevel.MEMORY_AND_DISK() );

    tunableSubscriber = new TunableOperationSubscriber( inputs,
      targets,
      null,
      sparkOperation,
      accumulators,
      subjects,
      null );

    Dataset<Row> inputDataset = inputs.get( inputSparkOperation );
    assertNotNull( inputDataset );
    assertEquals( 10, inputDataset.queryExecution().toRdd().getNumPartitions() );

    Dataset<Row> underTest = tunableSubscriber.getDatasetInput().orElseGet( null );

    assertNotNull( underTest );
    assertEquals( 99, underTest.queryExecution().toRdd().getNumPartitions() );
    assertEquals( StorageLevel.MEMORY_AND_DISK(), underTest.storageLevel() );
    assertTrue( underTest.storageLevel().useMemory() );
  }

  @Test public void coalesceWhenWeCan() {
    sparkOperation = new StubTunableOperation( operation );
    ( (BaseSparkOperation) sparkOperation ).setNumPartitions( 1 );
    ( (BaseSparkOperation) sparkOperation ).setCoalesceBefore( true );

    tunableSubscriber = new TunableOperationSubscriber( inputs,
      targets,
      null,
      sparkOperation,
      accumulators,
      subjects,
      null );

    Dataset<Row> inputDataset = inputs.get( inputSparkOperation );
    assertNotNull( inputDataset );
    assertEquals( 10, inputDataset.queryExecution().toRdd().getNumPartitions() );

    Dataset<Row> underTest = tunableSubscriber.getDatasetInput().orElseGet( null );

    assertNotNull( underTest );
    assertEquals( 1, underTest.queryExecution().toRdd().getNumPartitions() );
    assertTrue( underTest.queryExecution().toRdd().getNumPartitions() < inputDataset.queryExecution().toRdd()
      .getNumPartitions() );
  }

  @Test public void coalesceWhenWeCannt() {
    sparkOperation = new StubTunableOperation( operation );
    ( (BaseSparkOperation) sparkOperation ).setNumPartitions( 99 );
    ( (BaseSparkOperation) sparkOperation ).setCoalesceBefore( true );

    tunableSubscriber = new TunableOperationSubscriber( inputs,
      targets,
      null,
      sparkOperation,
      accumulators,
      subjects,
      null );

    Dataset<Row> inputDataset = inputs.get( inputSparkOperation );
    assertNotNull( inputDataset );
    assertEquals( 10, inputDataset.queryExecution().toRdd().getNumPartitions() );

    Dataset<Row> underTest = tunableSubscriber.getDatasetInput().orElseGet( null );

    assertNotNull( underTest );
    /**
     * [BACKLOG-32460]
     * Because we are not taking the performance impact of calling rdd().getNumPartitions()
     * If the user tries to coalesce to a higher number of partitions, the request if ignored by Spark
     */
    assertEquals( 10, underTest.queryExecution().toRdd().getNumPartitions() );
    assertTrue( underTest.queryExecution().toRdd().getNumPartitions() >= inputDataset.queryExecution().toRdd()
      .getNumPartitions() );
  }

  @Test public void repartionByColumn() {
    sparkOperation = new StubTunableOperation( operation );
    ( (BaseSparkOperation) sparkOperation ).setNumPartitions( 99 );
    ( (BaseSparkOperation) sparkOperation ).setRepartitionColumns( "intColumn" );

    tunableSubscriber = new TunableOperationSubscriber( inputs,
      targets,
      null,
      sparkOperation,
      accumulators,
      subjects,
      null );

    Dataset<Row> inputDataset = inputs.get( inputSparkOperation );
    assertNotNull( inputDataset );
    assertEquals( 10, inputDataset.queryExecution().toRdd().getNumPartitions() );

    Dataset<Row> underTest = tunableSubscriber.getDatasetInput().orElseGet( null );

    assertNotNull( underTest );
    assertEquals( 99, underTest.queryExecution().toRdd().getNumPartitions() );
    String repartitionPlan = underTest.queryExecution().logical().toString().replace( "\n", "" );
    String regex = "\'RepartitionByExpression \\[\'intColumn\\].*\\[intColumn#[0-9]+, stringColumn#[0-9]+\\]";
    assertTrue( repartitionPlan.matches( regex ) );
  }

  @Test public void repartionByMultipleColumns() {
    sparkOperation = new StubTunableOperation( operation );
    ( (BaseSparkOperation) sparkOperation ).setNumPartitions( 99 );
    ( (BaseSparkOperation) sparkOperation ).setRepartitionColumns( "intColumn,stringColumn" );

    tunableSubscriber = new TunableOperationSubscriber( inputs,
      targets,
      null,
      sparkOperation,
      accumulators,
      subjects,
      null );

    Dataset<Row> inputDataset = inputs.get( inputSparkOperation );
    assertNotNull( inputDataset );
    assertEquals( 10, inputDataset.queryExecution().toRdd().getNumPartitions() );

    Dataset<Row> underTest = tunableSubscriber.getDatasetInput().orElseGet( null );

    assertNotNull( underTest );
    assertEquals( 99, underTest.queryExecution().toRdd().getNumPartitions() );
    String repartitionPlan = underTest.queryExecution().logical().toString().replace( "\n", "" );
    String regex =
      "\'RepartitionByExpression \\[\'intColumn, 'stringColumn\\].*\\[intColumn#[0-9]+, stringColumn#[0-9]+\\]";
    assertTrue( repartitionPlan.matches( regex ) );
  }

  @Test public void checkPrecedenceOfCachingVsPersistance() {
    sparkOperation = new StubTunableOperation( operation );
    ( (BaseSparkOperation) sparkOperation ).setCacheBefore( true );
    ( (BaseSparkOperation) sparkOperation ).setPersistTypeBefore( StorageLevel.DISK_ONLY() );

    tunableSubscriber = new TunableOperationSubscriber( inputs,
      targets,
      null,
      sparkOperation,
      accumulators,
      subjects,
      null );

    Dataset<Row> inputDataset = inputs.get( inputSparkOperation );
    assertNotNull( inputDataset );
    assertEquals( 10, inputDataset.queryExecution().toRdd().getNumPartitions() );

    Dataset<Row> underTest = tunableSubscriber.getDatasetInput().orElseGet( null );

    assertNotNull( underTest );
    assertEquals( StorageLevel.DISK_ONLY(), underTest.storageLevel() );
    assertFalse( underTest.storageLevel().useMemory() );
  }

  @Test
  public void shouldApplyTuningToInputDataset() {
    sparkOperation = new StubTunableOperation( operation );
    ( (BaseSparkOperation) sparkOperation ).setNumPartitions( 5 );

    tunableSubscriber = new TunableOperationSubscriber( inputs,
      targets,
      null,
      sparkOperation,
      accumulators,
      subjects,
      null );

    Dataset<Row> inputDataset = inputs.get( inputSparkOperation );
    assertNotNull( inputDataset );
    assertEquals( 10, inputDataset.queryExecution().toRdd().getNumPartitions() );

    Dataset<Row> underTest = tunableSubscriber.getDatasetInput().orElseGet( null );

    assertNotNull( underTest );
    assertEquals( 5, underTest.queryExecution().toRdd().getNumPartitions() );
  }

  @Test
  public void shouldApplyTuningToInputDatasets() {
    sparkOperation = new StubSparkOperation( operation );
    ( (BaseSparkOperation) sparkOperation ).setNumPartitions( 5 );


    when( operation2.getId() ).thenReturn( "something2" );
    SparkOperation input2SparkOperation = new StubSparkOperation( operation2 );
    inputs.put( input2SparkOperation, getStubDataset() );

    tunableSubscriber = new TunableOperationSubscriber( inputs,
      targets,
      null,
      sparkOperation,
      accumulators,
      subjects,
      null );

    Dataset<Row> inputDataset = inputs.get( input2SparkOperation );
    assertNotNull( inputDataset );
    assertEquals( 10, inputDataset.queryExecution().toRdd().getNumPartitions() );

    Map<SparkOperation, Dataset<Row>> underTest = tunableSubscriber.getDatasetInputs();

    assertEquals( 2, underTest.size() );

    underTest.forEach( ( k, v ) -> {
      assertNotNull( v );
      assertEquals( 5, v.queryExecution().toRdd().getNumPartitions() );
    } );
  }

  @Test
  public void shouldParseCommaSeparatedStringsToColumns() {
    sparkOperation = new StubTunableOperation( operation );
    ( (BaseSparkOperation) sparkOperation ).setNumPartitions( 5 );
    ( (BaseSparkOperation) sparkOperation ).setRepartitionColumns( "intColumn, stringColumn" );

    tunableSubscriber = new TunableOperationSubscriber( inputs,
      targets,
      null,
      sparkOperation,
      accumulators,
      subjects,
      null );

    Dataset<Row> underTest = tunableSubscriber.getDatasetInput().orElseGet( null );

    assertNotNull( underTest );
    assertEquals( 5, underTest.queryExecution().toRdd().getNumPartitions() );
  }

  @Test
  public void shouldGracefullyHandleInvalidColumnNames() {
    sparkOperation = new StubTunableOperation( operation );
    ( (BaseSparkOperation) sparkOperation ).setNumPartitions( 5 );
    ( (BaseSparkOperation) sparkOperation ).setRepartitionColumns( "intColumn, stringColumn, badColumn" );

    tunableSubscriber = new TunableOperationSubscriber( inputs,
      targets,
      null,
      sparkOperation,
      accumulators,
      subjects,
      null );

    Dataset<Row> underTest = tunableSubscriber.getDatasetInput().orElseGet( null );

    assertNotNull( underTest );
    assertEquals( 5, underTest.queryExecution().toRdd().getNumPartitions() );
  }

  private Dataset<Row> getStubDataset() {
    StructField[] structFields = new StructField[] {
      new StructField( "intColumn", DataTypes.IntegerType, true, Metadata.empty() ),
      new StructField( "stringColumn", DataTypes.StringType, true, Metadata.empty() )
    };

    StructType structType = new StructType( structFields );

    List<Row> rows = new ArrayList<>();
    rows.add( RowFactory.create( 1, "v1" ) );
    rows.add( RowFactory.create( 2, "v2" ) );

    return sparkSession.createDataFrame( rows, structType ).repartition( 10 );
  }
}
