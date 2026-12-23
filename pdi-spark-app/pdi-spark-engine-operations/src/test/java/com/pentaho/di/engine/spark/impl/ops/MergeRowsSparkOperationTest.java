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
import com.google.common.collect.ImmutableMap;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.test.PdiSparkEngineOpsTestUtil;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.exception.KettleStepException;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.step.StepIOMeta;
import org.pentaho.di.trans.step.StepInterface;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.step.errorhandling.StreamInterface;
import org.pentaho.di.trans.steps.mergerows.MergeRowsMeta;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class MergeRowsSparkOperationTest {
  @Mock Subscriber subscriber;
  @Mock SparkEngineContext sparkEngineContext;
  @Mock MetricsAccumulator metricsAccumulator;
  @Mock StepInterface step;
  @Mock Operation operation;
  @Mock Transformation trans;

  MergeRowsMeta mergeRowsMeta = new MergeRowsMeta();

  @Captor ArgumentCaptor<Dataset<Row>> outputDatasetCaptor;

  StepMeta stepMeta = new StepMeta();

  MergeRowsSparkOperation mergeRowsOperation;

  // mock step names w/ corresponding sparkops inputs and datasets
  @Mock StepIOMeta stepIOMeta;
  @Mock StreamInterface inputStepName1, inputStepName2;
  @Mock SparkOperation inputSparkOp1, inputSparkOp2;

  SparkSession sparkSession;
  JavaSparkContext javaSparkContext;

  @Before
  public void before() throws KettleStepException {

    // set initial values for mergeRows
    mergeRowsMeta.setFlagField( "outfield1" );
    mergeRowsMeta.setKeyFields( new String[] { "id" } );
    mergeRowsMeta.setValueFields( new String[] { "name" } );

    stepMeta.setStepMetaInterface( mergeRowsMeta );

    // mock stuff needed for names of steps
    when( inputStepName1.getStepname() ).thenReturn( "step1" );
    when( inputStepName2.getStepname() ).thenReturn( "step2" );
    when( stepIOMeta.getInfoStreams() ).thenReturn( ImmutableList.of( inputStepName1, inputStepName2 ) );
    mergeRowsMeta.setStepIOMeta( stepIOMeta );

    // now mock the inputs datasets to above names
    when( inputSparkOp1.getId() ).thenReturn( "step1" );
    when( inputSparkOp2.getId() ).thenReturn( "step2" );

    sparkSession = PdiSparkEngineOpsTestUtil.configureWithDefaults( SparkSession.builder() )
        .appName( this.getClass().getSimpleName() )
      .getOrCreate();

    javaSparkContext = new JavaSparkContext( sparkSession.sparkContext() );
  }

  @After
  public void after() throws IOException {
    PdiSparkEngineOpsTestUtil.close( sparkSession, javaSparkContext );
    sparkSession = null;
    javaSparkContext = null;
  }


  @Test
  public void testMergeRows() {
    // expect:10 rows total, 3 identical, 3 deleted, 2 new, 2 changed)
    testMergeRowsHelper( createReferenceDataset( false ), createComparisionDataset( false ),
      10, 2, 3, 3, 2 );
  }

  @Test
  public void testMergeRowsWithExtraColumns() {
    testMergeRowsHelper( createReferenceDataset( true ), createComparisionDataset( true ),
      10, 2, 3, 3, 2 );
  }

  @Test
  public void testMergeRowsColumnsBothInKeysAndValue() {
    mergeRowsMeta.setKeyFields( new String[] { "id", "name" } );
    mergeRowsMeta.setValueFields( new String[] { "id", "name" } );
    testMergeRowsHelper( createReferenceDataset( false ), createComparisionDataset( false ),
      12, 4, 3, 5, 0 );
  }


  @Test
  public void testMergeRowsColumnsBothInKeysAndValueWithExtraColumns() {
    mergeRowsMeta.setKeyFields( new String[] { "id", "name" } );
    mergeRowsMeta.setValueFields( new String[] { "id", "name" } );
    testMergeRowsHelper( createReferenceDataset( true ), createComparisionDataset( true ),
      12, 4, 3, 5, 0 );
  }


  protected void testMergeRowsHelper( Dataset<Row> referenceDataset, Dataset<Row> comparisionDataset,
                                      int totalRowsExpected,
                                      int newRowsExpected, int identicalRowsExpected, int deletedRowsExpected,
                                      int changedRowsExpected ) {
    when( subscriber.getDatasetInputs() ).thenReturn(
      ImmutableMap.of(
        inputSparkOp1, referenceDataset,
        inputSparkOp2, comparisionDataset )
    );

    // create spark operation and call main method apply()
    mergeRowsOperation = new MergeRowsSparkOperation( operation, null, stepMeta, javaSparkContext, sparkEngineContext );
    mergeRowsOperation.apply( subscriber );

    verify( subscriber ).setDatasetOutput( outputDatasetCaptor.capture() );

    List<Row> out = outputDatasetCaptor.getValue().collectAsList();

    // check result of expected size
    assertEquals( totalRowsExpected, out.size() );

    // check each row has a column with the compare result (named mergeRowsMeta.getFlagField(), "outfield1" )
    assertEquals( totalRowsExpected, out.stream().filter( r -> r.fieldIndex( "outfield1" ) >= 0 ).count() );

    // assert how many of each result type we have in our sample data
    Map<String, Long> rowsCount = out.stream()
      .collect( Collectors.groupingBy( r -> r.getString( r.fieldIndex( "outfield1" ) ), Collectors.counting() ) );

    assertEquals( Long.valueOf( newRowsExpected ), rowsCount.get( "new" ) );
    assertEquals( Long.valueOf( identicalRowsExpected ), rowsCount.get( "identical" ) );
    assertEquals( Long.valueOf( deletedRowsExpected ), rowsCount.get( "deleted" ) );
    if ( changedRowsExpected != 0 ) {
      assertEquals( Long.valueOf( changedRowsExpected ), rowsCount.get( "changed" ) );
    } else {
      assertNull( rowsCount.get( "changed" ) );
    }
  }

  @Test
  public void testMergeRowsEmptyComparision() {
    testMergeRowsEmptyComparisionHelper( createReferenceDataset( false ), createEmptyDataset( false ) );
  }

  @Test
  public void testMergeRowsEmptyComparisionWithExtraColumns() {
    testMergeRowsEmptyComparisionHelper( createReferenceDataset( true ), createEmptyDataset( true ) );
  }

  protected void testMergeRowsEmptyComparisionHelper( Dataset<Row> referenceDataset, Dataset<Row> comparisionDataset ) {

    when( subscriber.getDatasetInputs() ).thenReturn(
      ImmutableMap.of(
        inputSparkOp1, referenceDataset,
        inputSparkOp2, comparisionDataset )
    );

    // create spark operation and call main method apply()
    mergeRowsOperation = new MergeRowsSparkOperation( operation, null, stepMeta, javaSparkContext, sparkEngineContext );
    mergeRowsOperation.apply( subscriber );

    verify( subscriber ).setDatasetOutput( outputDatasetCaptor.capture() );

    List<Row> out = outputDatasetCaptor.getValue().collectAsList();

    // check result of expected size
    assertEquals( 8, out.size() );

    // check each row has a column with the compare result (named mergeRowsMeta.getFlagField(), "outfield1" )
    assertEquals( 8, out.stream().filter( r -> r.fieldIndex( "outfield1" ) >= 0 ).count() );

    // check all results are of type deleted
    assertEquals( 8,
      out.stream().filter( r -> "deleted".equals( r.getString( r.fieldIndex( "outfield1" ) ) ) ).count() );
  }


  @Test
  public void testMergeRowsEmptyReference() {
    testMergeRowsEmptyReferenceHelper( createEmptyDataset( false ), createComparisionDataset( false ) );
  }


  @Test
  public void testMergeRowsEmptyReferenceWithExtraColumns() {
    testMergeRowsEmptyReferenceHelper( createEmptyDataset( true ), createComparisionDataset( true ) );
  }

  protected void testMergeRowsEmptyReferenceHelper( Dataset<Row> referenceDataset, Dataset<Row> comparisionDataset ) {
    when( subscriber.getDatasetInputs() ).thenReturn(
      ImmutableMap.of(
        inputSparkOp1, referenceDataset,
        inputSparkOp2, comparisionDataset )
    );

    // create spark operation and call main method apply()
    mergeRowsOperation = new MergeRowsSparkOperation( operation, null, stepMeta, javaSparkContext, sparkEngineContext );
    mergeRowsOperation.apply( subscriber );

    verify( subscriber ).setDatasetOutput( outputDatasetCaptor.capture() );

    List<Row> out = outputDatasetCaptor.getValue().collectAsList();

    // check result of expected size
    assertEquals( 7, out.size() );

    // check each row has a column with the compare result (named mergeRowsMeta.getFlagField(), "outfield1" )
    assertEquals( 7, out.stream().filter( r -> r.fieldIndex( "outfield1" ) >= 0 ).count() );

    // check all results are of type deleted
    assertEquals( 7, out.stream().filter( r -> "new".equals( r.getString( r.fieldIndex( "outfield1" ) ) ) ).count() );
  }


  @Test
  public void testMergeRowsEmptyReferenceAndComparision() {
    testMergeRowsEmptyReferenceAndComparisionHelper( createEmptyDataset( false ), createEmptyDataset( false ) );
  }

  @Test
  public void testMergeRowsEmptyReferenceAndComparisionWithExtraColumns() {
    testMergeRowsEmptyReferenceAndComparisionHelper( createEmptyDataset( true ), createEmptyDataset( true ) );
  }


  protected void testMergeRowsEmptyReferenceAndComparisionHelper( Dataset<Row> referenceDataset,
                                                                  Dataset<Row> comparisionDataset ) {
    when( subscriber.getDatasetInputs() ).thenReturn(
      ImmutableMap.of(
        inputSparkOp1, referenceDataset,
        inputSparkOp2, comparisionDataset )
    );

    // create spark operation and call main method apply()
    mergeRowsOperation = new MergeRowsSparkOperation( operation, null, stepMeta, javaSparkContext, sparkEngineContext );
    mergeRowsOperation.apply( subscriber );

    verify( subscriber ).setDatasetOutput( outputDatasetCaptor.capture() );

    List<Row> out = outputDatasetCaptor.getValue().collectAsList();

    // check result of expected size
    assertEquals( 0, out.size() );
  }


  @Test
  public void testMergeRowsEngineIntegration() {
    // AKA improve coverage :-)
    mergeRowsOperation = new MergeRowsSparkOperation( operation, null, stepMeta, javaSparkContext, sparkEngineContext );
    assertTrue( mergeRowsOperation.getLogicalOperation().isPresent() );

    assertTrue( MergeRowsSparkOperation.factory() instanceof SparkOperationFactory );
  }


  @Test
  public void testMergeRowsWithOnlyStep1ThrowsException() {

    // only one of steps is filled, should throw an Exception
    when( subscriber.getDatasetInputs() ).thenReturn(
      ImmutableMap.of(
        inputSparkOp1, createReferenceDataset( false ) )
    );
    // create spark operation and call main method apply()
    mergeRowsOperation = new MergeRowsSparkOperation( operation, null, stepMeta, javaSparkContext, sparkEngineContext );
    assertThrows( IllegalArgumentException.class, () -> mergeRowsOperation.apply( subscriber ) );
  }

  @Test
  public void testMergeRowsWithOnlyStep2ThrowsException() {

    // only one of steps is filled, should throw an Exception
    when( subscriber.getDatasetInputs() ).thenReturn(
      ImmutableMap.of(
        inputSparkOp2, createComparisionDataset( false ) )
    );
    // create spark operation and call main method apply()
    mergeRowsOperation = new MergeRowsSparkOperation( operation, null, stepMeta, javaSparkContext, sparkEngineContext );
    assertThrows( IllegalArgumentException.class, () -> mergeRowsOperation.apply( subscriber ) );
  }


  /* BACKLOG-46097: Enforce column header consistency through column alignment by header.
  In PDI, data is validated up front to ensure that both the reference and comparison data have the same columns
  in the same order. Spark's union operations are position based, not name based, so we needed to ensure that the data
  flowing into the union has been correctly aligned. This test case ensures that the updated logic holds, such that
  the PDI and Spark engines both produce the same output.
   */
  @Test
  public void testMergeRowsColumnOrderMismatch() {
    // Reference schema:   [groupseq: Int, seq: Int]
    // Comparison schema:  [seq: Int, groupseq: Int]  <- same data, different column order
    // allColumns Seq order: [seq, groupseq] (key "seq" first)
    // Without selectExpr guard on unchangedDs, union swaps: seq=100 and groupseq=1 (bug).
    // With fix: seq=1 and groupseq=100 (correct).
    mergeRowsMeta.setKeyFields( new String[] { "seq" } );
    mergeRowsMeta.setValueFields( new String[] { "groupseq" } );

    StructType refSchema = new StructType()
      .add( "groupseq", DataTypes.IntegerType )
      .add( "seq", DataTypes.IntegerType );
    StructType compSchema = new StructType()
      .add( "seq", DataTypes.IntegerType )
      .add( "groupseq", DataTypes.IntegerType );

    // Reference rows: groupseq=100,seq=1 and groupseq=200,seq=2
    List<Row> refRows = ImmutableList.of(
      RowFactory.create( 100, 1 ),
      RowFactory.create( 200, 2 )
    );
    // Same data, columns reversed to match comparison schema
    List<Row> compRows = ImmutableList.of(
      RowFactory.create( 1, 100 ),
      RowFactory.create( 2, 200 )
    );

    when( subscriber.getDatasetInputs() ).thenReturn(
      ImmutableMap.of(
        inputSparkOp1, sparkSession.createDataFrame( refRows, refSchema ),
        inputSparkOp2, sparkSession.createDataFrame( compRows, compSchema ) )
    );

    mergeRowsOperation = new MergeRowsSparkOperation( operation, null, stepMeta, javaSparkContext, sparkEngineContext );
    mergeRowsOperation.apply( subscriber );

    verify( subscriber ).setDatasetOutput( outputDatasetCaptor.capture() );
    List<Row> out = outputDatasetCaptor.getValue().collectAsList();

    assertEquals( 2, out.size() );
    // All rows should be classified as "identical" (unchanged) by MergeRows - the same data values
    // exist in both datasets; only the schema column ordering differs between the two inputs
    assertEquals( 2,
      out.stream().filter( r -> "identical".equals( r.getString( r.fieldIndex( "outfield1" ) ) ) ).count() );
    // Assert exact pairings: seq=1 must be paired with groupseq=100, seq=2 with groupseq=200.
    // A column swap bug would produce seq=100,groupseq=1 and seq=200,groupseq=2 instead.
    Map<Integer, Integer> seqToGroupseq = out.stream()
      .collect( Collectors.toMap(
        r -> r.getInt( r.fieldIndex( "seq" ) ),
        r -> r.getInt( r.fieldIndex( "groupseq" ) ) ) );
    assertEquals( Integer.valueOf( 100 ), seqToGroupseq.get( 1 ) );
    assertEquals( Integer.valueOf( 200 ), seqToGroupseq.get( 2 ) );
  }

  // HELPER METHODS

  // helper method - create a default schema for our tests
  protected StructType createRefStructType( boolean addExtraField ) {
    StructType st = new StructType()
      .add( "id", DataTypes.IntegerType )
      .add( "name", DataTypes.StringType );
    return addExtraField ? st.add( "extraField1", DataTypes.StringType ) : st;
  }


  // helper method - ref. dataset
  protected Dataset<Row> createReferenceDataset( boolean addExtraField ) {
    List<Row> rows;
    if ( addExtraField ) {
      rows = ImmutableList.<Row>builder()
        .add( RowFactory.create( 1, "A", "efv1" ) )
        .add( RowFactory.create( 2, "B", "efv2" ) )
        .add( RowFactory.create( 3, "C", "efv3" ) )
        .add( RowFactory.create( 4, "D", "efv4" ) )
        .add( RowFactory.create( 5, "E", "efv5" ) )
        .add( RowFactory.create( 6, "F", "efv6" ) )
        .add( RowFactory.create( 8, "H", "efv8" ) )
        .add( RowFactory.create( 10, "J", "efv10" ) )
        .build();
    } else {
      rows = ImmutableList.<Row>builder()
        .add( RowFactory.create( 1, "A" ) )
        .add( RowFactory.create( 2, "B" ) )
        .add( RowFactory.create( 3, "C" ) )
        .add( RowFactory.create( 4, "D" ) )
        .add( RowFactory.create( 5, "E" ) )
        .add( RowFactory.create( 6, "F" ) )
        .add( RowFactory.create( 8, "H" ) )
        .add( RowFactory.create( 10, "J" ) )
        .build();
    }
    return sparkSession.createDataFrame( rows, createRefStructType( addExtraField ) );
  }


  // helper method - comparision dataset
  protected Dataset<Row> createComparisionDataset( boolean addExtraField ) {
    List<Row> rows;
    if ( addExtraField ) {
      rows = ImmutableList.<Row>builder()
        .add( RowFactory.create( 3, "C", "efv3" ) )  // same
        .add( RowFactory.create( 4, "D2", "efv4" ) ) // changed
        .add( RowFactory.create( 5, "E", "efv5" ) )  // same
        .add( RowFactory.create( 6, "F2", "efv6" ) ) // changed
        .add( RowFactory.create( 7, "F", "efv7" ) )  // new
        .add( RowFactory.create( 8, "H", "efv8" ) )  // same
        .add( RowFactory.create( 9, "J", "efv9" ) )  // new
        .build();
    } else {
      rows = ImmutableList.<Row>builder()
        .add( RowFactory.create( 3, "C" ) )  // same
        .add( RowFactory.create( 4, "D2" ) ) // changed
        .add( RowFactory.create( 5, "E" ) )  // same
        .add( RowFactory.create( 6, "F2" ) ) // changed
        .add( RowFactory.create( 7, "F" ) )  // new
        .add( RowFactory.create( 8, "H" ) )  // same
        .add( RowFactory.create( 9, "J" ) )  // new
        .build();
    }

    return sparkSession.createDataFrame( rows, createRefStructType( addExtraField ) );
  }

  // helper method - empty dataset with structure
  protected Dataset<Row> createEmptyDataset( boolean addExtraField ) {
    return sparkSession.createDataFrame( ImmutableList.of(), createRefStructType( addExtraField ) );
  }


}
