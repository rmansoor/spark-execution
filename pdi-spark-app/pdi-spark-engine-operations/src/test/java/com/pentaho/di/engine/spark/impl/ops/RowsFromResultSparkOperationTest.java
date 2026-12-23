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
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.execution.OperationDependency;
import com.pentaho.di.engine.spark.impl.subscribers.OperationSubscriberFactory;
import com.pentaho.di.engine.spark.impl.test.PdiSparkEngineOpsTestUtil;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.OperationSubjects;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.trans.TransMeta;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Created by ccaspanello on 2/6/18.
 */
public class RowsFromResultSparkOperationTest extends BaseSparkTest {

  private Dataset<Row> dataFrame;
  private SparkEngineContext executionContext;
  SparkSession sparkSession;

  @Before
  public void before() throws Exception {
    super.before();
    sparkSession = PdiSparkEngineOpsTestUtil.configureWithDefaults( SparkSession.builder() )
      .appName( this.getClass().getSimpleName() )
      .getOrCreate();
    dataFrame = sparkSession
      .createDataFrame( Arrays.asList( mock( Row.class ), mock( Row.class ) ), new StructType() );
    executionContext = mock( SparkEngineContext.class );
    when( executionContext.getInitialDataset() ).thenReturn( Optional.of( dataFrame ) );
    when( pluginRegistry.getOperationFactoryByStepId( "RowsFromResult" ) )
      .thenReturn( RowsFromResultSparkOperation.factory() );
  }

  @After
  public void after() throws IOException {
    PdiSparkEngineOpsTestUtil.close( sparkSession, null );
    sparkSession = null;
  }

  @Test
  public void test() throws Exception {
    TransMeta transMeta = getTransMeta( "subTransChild.ktr" );
    Transformation transformation = TransMetaConverter.convert( transMeta );

    String id = "Get rows from result";
    Operation operation = new Operation( id, (org.pentaho.di.engine.model.Transformation) transformation );

    SparkOperation sparkOperation =
      RowsFromResultSparkOperation
        .factory().getOperation( operation, transformation, transMeta.findStep( id ), javaSparkContext, executionContext );

    Subscriber subscriber = mock( Subscriber.class );
    Set<SparkOperation> operations = new HashSet<>();
    operations.add( sparkOperation );
    when( subscriber.getExpectedOutputs() ).thenReturn( operations );
    doReturn( new MetricsAccumulator( javaSparkContext, "operationID" ) ).when( subscriber ).getMetricsAccumulator();
    sparkOperation.apply( subscriber );
    verify( subscriber ).setDatasetOutput( any( Dataset.class ) );

    assertEquals( id, sparkOperation.getId() );
    assertEquals( operation, sparkOperation.getLogicalOperation().get() );
  }

  @Test
  public void testPreparingDataset() throws Exception {
    TransMeta transMeta = getTransMeta( "subTransChild.ktr" );
    Transformation transformation = TransMetaConverter.convert( transMeta );

    String id = "Get rows from result";
    Operation operation = new Operation( id, (org.pentaho.di.engine.model.Transformation) transformation );

    SparkOperation sparkOperation =
      RowsFromResultSparkOperation
        .factory().getOperation( operation, transformation, transMeta.findStep( id ), javaSparkContext, executionContext );
    Subscriber subscriber = spy( OperationSubscriberFactory.create(
      new HashMap<>(),
      new ImmutableMap.Builder<SparkOperation, OperationDependency>().build(),
      null,
      sparkOperation,
      new HashMap<>(),
      new OperationSubjects( null, null, null, null, null ),
      null ) );

    Set<SparkOperation> operations = new HashSet<>();
    operations.add( sparkOperation );
    when( subscriber.getExpectedOutputs() ).thenReturn( operations );
    doReturn( new MetricsAccumulator( javaSparkContext, "operationID" ) ).when( subscriber ).getMetricsAccumulator();
    doNothing().when( subscriber ).setDatasetOutput( any( Dataset.class ) );
    sparkOperation.apply( subscriber );

    // Test nothing happened to the dataset since no tuning options were set
    ArgumentCaptor<Dataset> datasetArgumentCaptor = ArgumentCaptor.forClass( Dataset.class );
    verify( subscriber ).prepareDataset( datasetArgumentCaptor.capture() );
    assertEquals( dataFrame, datasetArgumentCaptor.getValue() );
    verify( subscriber ).setDatasetOutput( dataFrame );

    // Test tuning was applied to the dataset
    ( (BaseSparkOperation) sparkOperation ).setNumPartitions( 2 );
    subscriber = spy( OperationSubscriberFactory.create(
      new HashMap<>(),
      new ImmutableMap.Builder<SparkOperation, OperationDependency>().build(),
      null,
      sparkOperation,
      new HashMap<>(),
      new OperationSubjects( null, null, null, null, null ),
      null ) );
    sparkOperation.apply( subscriber );
    verify( subscriber ).prepareDataset( datasetArgumentCaptor.capture() );
    assertEquals( dataFrame, datasetArgumentCaptor.getValue() );

    ArgumentCaptor<Dataset> outputDatasetCaptor = ArgumentCaptor.forClass( Dataset.class );
    verify( subscriber ).setDatasetOutput( outputDatasetCaptor.capture() );
    assertEquals( 2, outputDatasetCaptor.getValue().queryExecution().toRdd().getNumPartitions() );
  }
}
