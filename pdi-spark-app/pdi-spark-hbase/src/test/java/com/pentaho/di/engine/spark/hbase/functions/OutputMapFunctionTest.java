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
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.util.SerializableStepMeta;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class OutputMapFunctionTest {
  private static final String STEP_NAME = "HBaseOutput";
  private OutputMapFunction stubMapFunction;
  private KettleRow stubRow;

  @Mock
  private StepMeta stepMeta;

  @Mock
  private MetricsAccumulator metricsAccumulator;

  @Mock
  private TransMeta transMeta;

  @Mock
  private RowMetaInterface rowMetaInterface;

  @Before
  public void setup() throws Exception {
    KettleEnvironment.init();
    when( stepMeta.getName() ).thenReturn( STEP_NAME );
    when( stepMeta.getStepMetaInterface() ).thenReturn( StubUtil.stubOutputStepMeta() );
    when( stepMeta.getParentTransMeta() ).thenReturn( transMeta );
    when( transMeta.getPrevStepFields( any( String.class ) ) ).thenReturn( rowMetaInterface );
    when( rowMetaInterface.getValueMetaList() ).thenReturn( StubUtil.stubInputFields() );
    stubMapFunction = new OutputMapFunction( stepMeta, metricsAccumulator );
    stubRow = StubUtil.stubKettleRow();
  }

  @Test
  public void mappingFunctionTest() {
    Tuple2<ImmutableBytesWritable, Put> output = null;
    try {
      output = stubMapFunction.call( stubRow );
    } catch ( Exception ex ) {
      System.out.println( ex.getMessage() );
    }

    assertNotNull( output );
  }

  @Test
  public void configSerializationTest() {
    stubMapFunction.setConfig( "OutputMapFunction-meta", new SerializableStepMeta( stepMeta ) );
    Map<String, Serializable> config = stubMapFunction.getConfig();

    assertNotNull( config );
    assertEquals( 2, config.size() );
  }
}
