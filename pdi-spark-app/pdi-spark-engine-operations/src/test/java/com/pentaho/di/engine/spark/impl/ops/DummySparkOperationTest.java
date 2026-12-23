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
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.trans.TransMeta;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DummySparkOperationTest extends BaseSparkTest {
  @Mock
  Subscriber subscriber;
  @Captor
  private ArgumentCaptor<Dataset<Row>> outputCaptor;
  private TransMeta transMeta;
  private Transformation transformation;
  private RowMetaInterface rowMeta;
  private DummySparkOperation dummySparkOperation;

  private Dataset<Row> ds;

  @Before
  public void setup() throws Exception {
    String stepId = "Dummy";
    String stepName = "Dummy (do nothing)";

    when( pluginRegistry.getOperationFactoryByStepId( stepId ) )
      .thenReturn( DummySparkOperation.factory() );

    transMeta = getTransMeta( "Dummy.ktr" );
    transformation = TransMetaConverter.convert( transMeta );

    Operation operation = new Operation( stepName, (org.pentaho.di.engine.model.Transformation) transformation );
    rowMeta = MetaHelper.getRowMeta( transMeta, stepName );

    dummySparkOperation = (DummySparkOperation) DummySparkOperation.factory()
      .getOperation( operation, transformation, transMeta.findStep( stepName ), javaSparkContext, executionContext );

    StructType structType = new StructTypeMapper( rowMeta ).schema();

    ds =
      sparkSession.createDataFrame( Arrays.asList( RowFactory.create( "A", "1" ), RowFactory.create( "C", "3" ) ),
        structType );

    when( subscriber.getDatasetInput() ).thenReturn( Optional.of( ds ) );
    doReturn( new MetricsAccumulator( javaSparkContext, "operationID" ) ).when( subscriber ).getMetricsAccumulator();
  }

  @Test
  public void dummyOperationTest() {
    dummySparkOperation.apply( subscriber );

    verify( subscriber ).setDatasetOutput( any( Dataset.class ) );
  }

  @Test
  public void verifyDatasetOutput() {
    dummySparkOperation.apply( subscriber );

    verify( subscriber ).setDatasetOutput( outputCaptor.capture() );

    List<Row> result = outputCaptor.getValue().collectAsList();
    List<Row> expected = ds.collectAsList();

    assertEquals( 2, result.size() );
    assertEquals( result, expected );
  }
}
