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
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.trans.TransMeta;

import java.util.Optional;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Created by ccaspanello on 2/6/18.
 */
public class RowsToResultSparkOperationTest extends BaseSparkTest {

  @Mock
  private Dataset<Row> dataFrame;
  private SparkEngineContext executionContext;

  @Before
  public void before() throws Exception {
    super.before();
    executionContext = mock( SparkEngineContext.class );
    when( executionContext.getInitialDataset() ).thenReturn( Optional.of( dataFrame ) );
    when( pluginRegistry.getOperationFactoryByStepId( "RowsToResult" ) )
      .thenReturn( RowsToResultSparkOperation.factory() );
  }

  @Test
  public void test() throws Exception {
    TransMeta transMeta = getTransMeta( "subTransChild.ktr" );
    Transformation transformation = TransMetaConverter.convert( transMeta );

    String id = "Copy rows to result";
    Operation operation = new Operation( id, (org.pentaho.di.engine.model.Transformation) transformation );

    SparkOperation sparkOperation =
      RowsToResultSparkOperation
        .factory().getOperation( operation, transformation, transMeta.findStep( id ), javaSparkContext, executionContext );

    Subscriber subscriber = mock( Subscriber.class );
    when( subscriber.getDatasetInput() ).thenReturn( Optional.of( dataFrame ) );
    doReturn( new MetricsAccumulator( javaSparkContext, "operationID" ) ).when( subscriber ).getMetricsAccumulator();
    sparkOperation.apply( subscriber );

    assertEquals( id, sparkOperation.getId() );
    assertEquals( operation, sparkOperation.getLogicalOperation().get() );
  }
}
