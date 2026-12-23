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
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.spi.RowUtil;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.StructType;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaInteger;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.steps.mergejoin.MergeJoinMeta;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class MergeJoinSparkOperationTest extends BaseSparkTest {
  private static final String MERGE_JOIN_STEP_NAME = "MergeJoin";
  private static final String INPUT1_STEP_NAME = "Input1";
  private static final String INPUT2_STEP_NAME = "Input2";

  private org.pentaho.di.engine.model.Transformation transformation = null;
  private RowMetaInterface input1Meta, input2Meta, resultMeta;
  private Operation mergeJoinOp;
  private MergeJoinSparkOperation mergeJoinOperation;
  private MergeJoinMeta mergeJoinMeta;
  private Dataset<Row> ds1, ds2;

  @Mock private ExecutionContext executionContext;
  @Mock private Subscriber subscriber;
  @Mock private SparkOperation input1op, input2op;
  @Mock private MetricsAccumulator metricsAccumulator;

  @Before
  public void setup() throws Exception {
    KettleEnvironment.init();

    TransMeta meta = new TransMeta( getClass().getClassLoader().getResource( "MergeJoin.ktr" ).getFile() );
    transformation = (org.pentaho.di.engine.model.Transformation) TransMetaConverter.convert( meta );

    input1Meta = new RowMeta();
    input1Meta.addValueMeta( new ValueMetaInteger( "key1" ) );
    input1Meta.addValueMeta( new ValueMetaString( "value1" ) );

    input2Meta = new RowMeta();
    input2Meta.addValueMeta( new ValueMetaInteger( "key2" ) );
    input2Meta.addValueMeta( new ValueMetaString( "value2" ) );

    resultMeta = new RowMeta();
    resultMeta.addRowMeta( input1Meta );
    resultMeta.addRowMeta( input2Meta );

    TransMeta transMeta = MetaHelper.getTransMeta( transformation, null );
    mergeJoinOp = (Operation) transformation.getOperations().stream()
      .filter( op -> op.getId().equals( MERGE_JOIN_STEP_NAME ) ).findFirst()
      .orElseThrow( () -> new RuntimeException( "Can not find operation with id " + MERGE_JOIN_STEP_NAME ) );

    mergeJoinMeta = MetaHelper.getTypedStepMeta( transMeta.findStep( MERGE_JOIN_STEP_NAME ), MergeJoinMeta.class );

    mergeJoinOperation = new MergeJoinSparkOperation( mergeJoinOp, transformation,
      transMeta.findStep( MERGE_JOIN_STEP_NAME ), javaSparkContext, executionContext );

    StructType structType1 = new StructTypeMapper( input1Meta ).schema();
    StructType structType2 = new StructTypeMapper( input2Meta ).schema();
    ds1 = sparkSession.createDataFrame( ImmutableList.<Row>builder()
      .add( RowFactory.create( 1L, "value11" ) )
      .add( RowFactory.create( 2L, "value12" ) )
      .build(), structType1 );
    ds2 = sparkSession.createDataFrame( ImmutableList.<Row>builder()
      .add( RowFactory.create( 2L, "value22" ) )
      .add( RowFactory.create( 3L, "value23" ) )
      .build(), structType2 );

    when( input1op.getId() ).thenReturn( INPUT1_STEP_NAME );
    when( input2op.getId() ).thenReturn( INPUT2_STEP_NAME );

    when( subscriber.getDatasetInputs() ).thenReturn( ImmutableMap.of( input1op, ds1, input2op, ds2 ) );
    metricsAccumulator = new MetricsAccumulator( javaSparkContext, MERGE_JOIN_STEP_NAME );
  }

  @Test
  public void testInnerJoin() {
    mergeJoinMeta.setJoinType( "INNER" );
    mergeJoinOperation.apply( subscriber );

    ArgumentCaptor<Dataset> outputCaptor = ArgumentCaptor.forClass( Dataset.class );
    verify( subscriber ).setDatasetOutput( outputCaptor.capture() );

    List<Row> rows = outputCaptor.getValue().collectAsList();
    assertEquals( 1, rows.size() );

    testOutput( rows, new Object[][] { { 2L, "value12", 2L, "value22" } } );
  }

  @Test
  public void testLeftOuterJoin() {
    mergeJoinMeta.setJoinType( "LEFT OUTER" );
    mergeJoinOperation.apply( subscriber );

    ArgumentCaptor<Dataset> outputCaptor = ArgumentCaptor.forClass( Dataset.class );
    verify( subscriber ).setDatasetOutput( outputCaptor.capture() );

    List<Row> rows = outputCaptor.getValue().collectAsList();
    assertEquals( 2, rows.size() );

    testOutput( rows, new Object[][] { { 1L, "value11", null, null }, { 2L, "value12", 2L, "value22" } } );
  }

  @Test
  public void testRightOuterJoin() {
    mergeJoinMeta.setJoinType( "RIGHT OUTER" );
    mergeJoinOperation.apply( subscriber );

    ArgumentCaptor<Dataset> outputCaptor = ArgumentCaptor.forClass( Dataset.class );
    verify( subscriber ).setDatasetOutput( outputCaptor.capture() );

    List<Row> rows = outputCaptor.getValue().collectAsList();
    assertEquals( 2, rows.size() );

    testOutput( rows, new Object[][] { { 2L, "value12", 2L, "value22" }, { null, null, 3L, "value23" } } );
  }

  @Test
  public void testFullOuterJoin() {
    mergeJoinMeta.setJoinType( "FULL OUTER" );
    mergeJoinOperation.apply( subscriber );

    ArgumentCaptor<Dataset> outputCaptor = ArgumentCaptor.forClass( Dataset.class );
    verify( subscriber ).setDatasetOutput( outputCaptor.capture() );

    List<Row> rows = outputCaptor.getValue().collectAsList();
    assertEquals( 3, rows.size() );

    testOutput( rows,
      new Object[][] { { 1L, "value11", null, null }, { 2L, "value12", 2L, "value22" },
        { null, null, 3L, "value23" } } );
  }

  private void testOutput( List<Row> rows, Object[][] expected ) {
    boolean result = rows.stream().map( row -> {
      Object[] rowValues = new Object[ RowUtil.getColumnNames( row ).size() ];
      System.arraycopy( RowUtil.getObjects( row ), 0, rowValues, 0, rowValues.length );
      return rowValues;
    } ).map( rv ->
      Stream.of( expected ).map( ev -> Arrays.equals( ev, rv ) ).filter( equals -> equals ).findFirst().isPresent()
    ).allMatch( e -> e );

    assertTrue( result );
  }
}
