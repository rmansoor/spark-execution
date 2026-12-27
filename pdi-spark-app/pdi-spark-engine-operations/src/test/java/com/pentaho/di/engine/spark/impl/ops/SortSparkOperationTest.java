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
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.StructType;
import org.hamcrest.Matcher;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.trans.TransMeta;

import java.util.Arrays;
import java.util.Optional;

import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.hamcrest.MockitoHamcrest.argThat;

public class SortSparkOperationTest extends BaseSparkTest {

  @Mock
  private ExecutionContext executionContext;

  @Before
  public void before() throws Exception {
    super.before();
    when( pluginRegistry.getOperationFactoryByStepId( "SortRows" ) )
      .thenReturn( SortSparkOperation.factory() );
  }

  @Test
  public void testSortUsesAscendingCaseSensitiveFlags() throws Exception {
    TransMeta transMeta = getTransMeta( "simpleSort.ktr" );
    Transformation transformation = TransMetaConverter.convert( transMeta );

    String id = "Sort rows";
    Operation operation = new Operation( id, (org.pentaho.di.engine.model.Transformation) transformation );

    SparkOperation sparkOperation =
      SortSparkOperation
        .factory().getOperation( operation, transformation, transMeta.findStep( id ), javaSparkContext, executionContext );
    Subscriber subscriber = mock( Subscriber.class );
    doReturn( new MetricsAccumulator( javaSparkContext, "operationID" ) ).when( subscriber ).getMetricsAccumulator();

    // Struct Type
    RowMetaInterface rowMeta = MetaHelper.getRowMeta( transMeta, id );
    StructType structType = new StructTypeMapper( rowMeta ).schema();

    // Rows
    Row upperVim = RowFactory.create( "Vim", 999L, "a", date( "01-01-11" ) );
    Row lowerVim = RowFactory.create( "vim", 1L, "a", date( "01-02-12" ) );
    Row emacs = RowFactory.create( "emacs", 3L, "a", date( "10-22-16" ) );
    Row intellij = RowFactory.create( "Intellij", 12345L, "a", date( "05-19-88" ) );
    Row intellijB = RowFactory.create( "Intellij", 12345L, "b", date( "08-22-19" ) );
    Dataset<Row> ds =
      sparkSession.createDataFrame( Arrays.asList( upperVim, lowerVim, emacs, intellijB, intellij ), structType );

    when( subscriber.getDatasetInput() ).thenReturn( Optional.of( ds ) );
    sparkOperation.apply( subscriber );

    Matcher<Dataset<Row>> matcher = matchDataset( emacs, intellijB, intellij, upperVim, lowerVim );
    verify( subscriber ).setDatasetOutput( argThat( matcher ) );
  }

  /** apply() only plans: a Spark job here would compute the input once more (a full read, for a file input). */
  @Test
  public void applyRunsNoSparkJob() throws Exception {
    TransMeta transMeta = getTransMeta( "simpleSort.ktr" );
    Transformation transformation = TransMetaConverter.convert( transMeta );
    String id = "Sort rows";
    Operation operation = new Operation( id, (org.pentaho.di.engine.model.Transformation) transformation );
    SparkOperation sparkOperation = SortSparkOperation.factory()
      .getOperation( operation, transformation, transMeta.findStep( id ), javaSparkContext, executionContext );
    Subscriber subscriber = mock( Subscriber.class );
    doReturn( new MetricsAccumulator( javaSparkContext, "operationID" ) ).when( subscriber ).getMetricsAccumulator();
    StructType structType = new StructTypeMapper( MetaHelper.getRowMeta( transMeta, id ) ).schema();
    Dataset<Row> ds = sparkSession.createDataFrame(
      Arrays.asList( RowFactory.create( "vim", 1L, "a", date( "01-02-12" ) ) ), structType );
    when( subscriber.getDatasetInput() ).thenReturn( Optional.of( ds ) );

    java.util.concurrent.atomic.AtomicInteger jobs = new java.util.concurrent.atomic.AtomicInteger();
    org.apache.spark.scheduler.SparkListener listener = new org.apache.spark.scheduler.SparkListener() {
      @Override public void onJobStart( org.apache.spark.scheduler.SparkListenerJobStart jobStart ) {
        jobs.incrementAndGet();
      }
    };
    javaSparkContext.sc().addSparkListener( listener );
    try {
      sparkOperation.apply( subscriber );
      javaSparkContext.sc().listenerBus().waitUntilEmpty();
    } finally {
      javaSparkContext.sc().removeSparkListener( listener );
    }
    org.junit.Assert.assertEquals( "Spark jobs started by apply()", 0, jobs.get() );
  }
}
