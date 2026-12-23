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

package com.pentaho.di.engine.spark.hbase.functions;

import com.pentaho.di.engine.spark.hbase.utils.StubUtil;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.spi.RowUtil;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.spark.sql.Row;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import scala.Tuple2;

import java.io.Serializable;
import java.util.Map;

import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class InputMapFunctionTest {
  private static final String STEP_NAME = "HBaseInput";
  private Tuple2<ImmutableBytesWritable, Result> tuple;
  private InputMapFunction stubMapFunction;

  @Mock
  private StepMeta stepMeta;

  @Mock
  private TransMeta transMeta;

  @Mock
  private MetricsAccumulator metricsAccumulator;

  @Before
  public void setup() throws Exception {
    KettleEnvironment.init();
    RowMetaInterface fields = StubUtil.stubRowMeta();

    when( stepMeta.getStepMetaInterface() ).thenReturn( StubUtil.stubInputStepMeta() );
    stubMapFunction = new InputMapFunction( null, stepMeta, metricsAccumulator );

    Result r = Result.create( StubUtil.stubListOfCells() );

    ImmutableBytesWritable i = new ImmutableBytesWritable( Bytes.toBytes( "Rowkey" ) );

    tuple = new Tuple2<>( i, r );
  }

  @Test
  public void mappingFunctionTest() {
    Row output = stubMapFunction.call( tuple );

    Assert.assertNotNull( output );
    Assert.assertEquals( RowUtil.getColumnNames( output ).size(), RowUtil.getObjects( output ).length );
  }

  @Test
  public void configSerializationTest() {
    Map<String, Serializable> config = stubMapFunction.getConfig();

    Assert.assertNotNull( config );
    Assert.assertEquals( 2, config.size() );
  }
}
