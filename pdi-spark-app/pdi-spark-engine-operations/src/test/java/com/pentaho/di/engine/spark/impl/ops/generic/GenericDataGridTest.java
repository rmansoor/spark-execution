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

package com.pentaho.di.engine.spark.impl.ops.generic;

import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.CustomCollectionAccumulator;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.engine.spark.impl.ops.GenericSparkOperation;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.util.AccumulatorV2;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class GenericDataGridTest extends BaseSparkTest {

  @Mock
  private Subscriber subscriber;

  @Captor
  private ArgumentCaptor<CompletableFuture> outputCaptor;

  @Before
  public void before() throws Exception {
    super.before();
    doAnswer( runRunnable() ).when( subscriber ).registerDriverAction( any( Runnable.class ) );
    when( subscriber.getMetricsAccumulator() ).thenReturn( MetricsAccumulator.empty() );
    Map<String, AccumulatorV2> acccumulators = new HashMap<>();
    acccumulators.put( SparkEngineContext.TRANS_LOGGING_ACCUM, new CustomCollectionAccumulator<FunctionLogger>() );
    acccumulators.put( SparkEngineContext.OP_LOGGING_ACCUM, new CustomCollectionAccumulator<FunctionLogger>() );
    when( subscriber.getAccumulators() ).thenReturn( acccumulators );
  }

  @Test
  public void dataGridBasic() throws Exception {

    when( subscriber.getDatasetInput() ).thenReturn( Optional.empty() );

    GenericSparkOperation sparkOperation = createSparkOperation( "Data Grid - Basic", false );
    sparkOperation.apply( subscriber );
    verify( subscriber ).setDatasetOutput( outputCaptor.capture() );

    CompletableFuture<Dataset<Row>> result = outputCaptor.getValue();
    matchFutureDataset(
      RowFactory.create( 1, "value1" ),
      RowFactory.create( 2, "value2" ) )
      .matches( result );
  }

  @Test
  public void dataGridDates() throws Exception {

    when( subscriber.getDatasetInput() ).thenReturn( Optional.empty() );

    GenericSparkOperation sparkOperation = createSparkOperation( "Data Grid - Dates", false );
    sparkOperation.apply( subscriber );
    verify( subscriber ).setDatasetOutput( outputCaptor.capture() );

    CompletableFuture<Dataset<Row>> result = outputCaptor.getValue();
    matchFutureDataset(
      RowFactory.create( 1, "value1", date( "11-20-2018" ), time( "11-20-2018 14:15:16" ) ),
      RowFactory.create( 2, "value2", date( "12-20-2018" ), time( "12-20-2018 17:18:19" ) ) )
      .matches( result );
  }

  @Test
  public void dataGridDatesHavingTime() throws Exception {

    when( subscriber.getDatasetInput() ).thenReturn( Optional.empty() );

    GenericSparkOperation sparkOperation = createSparkOperation( "Data Grid - Dates having Time", false );
    sparkOperation.apply( subscriber );
    verify( subscriber ).setDatasetOutput( outputCaptor.capture() );

    CompletableFuture<Dataset<Row>> result = outputCaptor.getValue();
    matchFutureDataset(
      RowFactory.create( 1, "value1", time( "11-20-2018 11:12:13" ), time( "11-20-2018 14:15:16" ) ),
      RowFactory.create( 2, "value2", time( "12-20-2018 08:09:10" ), time( "12-20-2018 17:18:19" ) ) )
      .matches( result );
  }

  @Test
  public void calculator() throws Exception {

    RowMetaInterface rowMeta = getTransMeta( "datagrid.ktr" ).getStepFields( "Data Grid - Numbers" );
    StructType structType = new StructTypeMapper( rowMeta ).schema();

    List<Row> rows = Arrays.asList(
      RowFactory.create( 1L, "test1", new BigDecimal( "111111111111.1111" ), 1L, 1.1d ),
      RowFactory.create( 2L, "test2", new BigDecimal( "222222222222.2222" ), 2L, 2.2d ) );
    Dataset<Row> incomming = sparkSession.createDataFrame( rows, structType );

    when( subscriber.getDatasetInput() ).thenReturn( Optional.ofNullable( incomming ) );

    GenericSparkOperation sparkOperation = createSparkOperation( "Calculator", true );
    sparkOperation.apply( subscriber );
    verify( subscriber ).setDatasetOutput( outputCaptor.capture() );

    CompletableFuture<Dataset<Row>> result = outputCaptor.getValue();
    matchFutureDataset(
      RowFactory.create( 1, "test1",
        new BigDecimal( "111111111111.1111" ), 1L, 1.1d,
        new BigDecimal( "222222222222.2222" ), 2L, 2.2d ),
      RowFactory.create( 2, "test2",
        new BigDecimal( "222222222222.2222" ), 2L, 2.2d,
        new BigDecimal( "444444444444.4444" ), 4L, 4.4d ) )
      .matches( result );
  }

  private GenericSparkOperation createSparkOperation( String stepName, boolean parallelSafe ) throws Exception {
    TransMeta transMeta = getTransMeta( "datagrid.ktr" );
    Transformation transformation = TransMetaConverter.convert( transMeta );

    Operation operation = transformation.getOperations()
      .stream().filter( o -> o.getId().equals( stepName ) ).findFirst().get();
    StepMeta stepMeta = transMeta.findStep( stepName ).getStepMetaInterface().getParentStepMeta();
    return new GenericSparkOperation( javaSparkContext, operation, stepMeta, parallelSafe );
  }
}
