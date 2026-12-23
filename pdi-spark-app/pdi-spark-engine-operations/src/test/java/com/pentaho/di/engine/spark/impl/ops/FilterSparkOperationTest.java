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
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.spi.RowUtil;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.exception.KettleMissingPluginsException;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.core.exception.KettleXMLException;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.filterrows.FilterRowsMeta;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import static org.hamcrest.CoreMatchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class ) public class FilterSparkOperationTest extends BaseSparkTest {

  @Mock Subscriber subscriber;
  @Mock MetricsAccumulator metricsAccumulator;

  Object[] trueArray;
  Object[] falseArray;
  private FilterSparkOperation filterSparkOp;
  private SparkOperation trueSparkOp;
  private SparkOperation falseSparkOp;
  private SparkOperation noneSparkOp;

  @Before public void setup() throws KettleXMLException, KettleMissingPluginsException, KettlePluginException {
    TransMeta meta = getTransMeta( "simpleFilter.ktr" );
    Transformation transformation = TransMetaConverter.convert( meta );
    String id = "Filter rows";
    Operation operation = new Operation( id, (org.pentaho.di.engine.model.Transformation) transformation );

    TransMeta transMeta = MetaHelper.getTransMeta( transformation, null );
    FilterRowsMeta filterMeta =
      MetaHelper.getTypedStepMeta( transMeta.findStep( operation.getId() ), FilterRowsMeta.class );

    RowMeta rowMeta = new RowMeta();
    Stream.of( "foo", "bar" ).forEach( val -> rowMeta.addValueMeta( new ValueMetaString( val ) ) );
    trueArray = new Object[] { "dg1foo", "dg2bar" };
    Row row1 = new KettleRow( rowMeta, trueArray );

    falseArray = new Object[] { "dg2foo", "dg2bar" };
    Row row2 = new KettleRow( rowMeta, falseArray );

    Dataset<Row> inputDataset = sparkSession.createDataFrame( ImmutableList.of( row1, row2 ), row1.schema() );

    when( subscriber.getDatasetInput() ).thenReturn( Optional.of( inputDataset ) );
    when( subscriber.getMetricsAccumulator() ).thenReturn( metricsAccumulator );

    trueSparkOp = createSparkOp( filterMeta.getTrueStepname(), transformation, transMeta );
    falseSparkOp = createSparkOp( filterMeta.getFalseStepname(), transformation, transMeta );
    noneSparkOp = createSparkOp( id, transformation, transMeta );

    filterSparkOp =
      new FilterSparkOperation( operation, transformation, filterMeta.getParentStepMeta(), javaSparkContext, executionContext );

    lenient().when( pluginRegistry.getOperationFactoryByStepId( filterMeta.getParentStepMeta().getStepID() ) )
      .thenReturn( filterSparkOp.factory() );
  }

  @Test public void testFilterTrue() throws KettleXMLException, KettleMissingPluginsException {
    lenient().doAnswer( invocation -> {
      SparkOperation outputOp = (SparkOperation) invocation.getArguments()[ 0 ];
      CompletableFuture<Dataset<Row>> outputDataset = (CompletableFuture<Dataset<Row>>) invocation.getArguments()[ 1 ];
      List<Row> rows = outputDataset.get().collectAsList();

      assertEquals( 1, rows.size() );
      Object[] values = RowUtil.getObjects( rows.get( 0 ) );
      assertSame( trueSparkOp, outputOp );
      assertThat( values, is( trueArray ) );
      return null;
    } ).when( subscriber ).addDatasetOutput( any( SparkOperation.class ), any( CompletableFuture.class ) );

    when( subscriber.getExpectedOutputs() ).thenReturn( ImmutableSet.of( trueSparkOp ) );
    filterSparkOp.apply( subscriber );
  }

  @Test public void testFilterFalse() throws KettleXMLException, KettleMissingPluginsException {
    lenient().doAnswer( invocation -> {
      SparkOperation outputOp = (SparkOperation) invocation.getArguments()[ 0 ];
      CompletableFuture<Dataset<Row>> outputDataset = (CompletableFuture<Dataset<Row>>) invocation.getArguments()[ 1 ];
      List<Row> rows = outputDataset.get().collectAsList();

      assertEquals( 1, rows.size() );
      Object[] values = RowUtil.getObjects( rows.get( 0 ) );
      assertSame( falseSparkOp, outputOp );
      assertThat( values, is( falseArray ) );
      return null;
    } ).when( subscriber ).addDatasetOutput( any( SparkOperation.class ), any( CompletableFuture.class ) );

    when( subscriber.getExpectedOutputs() ).thenReturn( ImmutableSet.of( falseSparkOp ) );
    filterSparkOp.apply( subscriber );
  }

  @Test public void testFilterNoPath() throws KettleXMLException, KettleMissingPluginsException {
    lenient().doAnswer( invocation -> {
      SparkOperation outputOp = (SparkOperation) invocation.getArguments()[ 0 ];
      CompletableFuture<Dataset<Row>> outputDataset = (CompletableFuture<Dataset<Row>>) invocation.getArguments()[ 1 ];
      List<Row> rows = outputDataset.get().collectAsList();

      assertEquals( 0, rows.size() );
      assertSame( noneSparkOp, outputOp );
      return null;
    } ).when( subscriber ).addDatasetOutput( any( SparkOperation.class ), any( CompletableFuture.class ) );

    when( subscriber.getExpectedOutputs() ).thenReturn( ImmutableSet.of( noneSparkOp ) );
    filterSparkOp.apply( subscriber );
  }

  private SparkOperation createSparkOp( String id, Transformation transformation, TransMeta transMeta ) {
    Operation operation = new Operation( id, (org.pentaho.di.engine.model.Transformation) transformation );
    StepMeta stepMeta = transMeta.findStep( id );
    return new GenericSparkOperation( javaSparkContext, operation, stepMeta, true );
  }

}
