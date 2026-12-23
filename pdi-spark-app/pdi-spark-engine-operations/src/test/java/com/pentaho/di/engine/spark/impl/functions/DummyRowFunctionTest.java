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

package com.pentaho.di.engine.spark.impl.functions;

import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.Map;

import static org.junit.Assert.assertEquals;

@RunWith( MockitoJUnitRunner.class )
public class DummyRowFunctionTest {
  @Mock
  Subscriber subscriber;
  @Mock
  MetricsAccumulator metricsAccumulator;
  Iterator<Row> rows;
  private DummyRowFunction dummyRowFunction;

  @Before
  public void setup() {
    rows = new ArrayList<Row>() {
      {
        add( RowFactory.create( "one" ) );
        add( RowFactory.create( "two" ) );
      }
    }.iterator();

  }

  @Test
  public void testOutput() throws Exception {
    dummyRowFunction = new DummyRowFunction( null, metricsAccumulator );
    Iterator<Row> out = dummyRowFunction.call( rows );

    Row row = out.next();

    assertEquals( "one", row.getString( 0 ) );
  }

  @Test
  public void testConfig() throws Exception {
    dummyRowFunction = new DummyRowFunction( null, metricsAccumulator );
    Map<String, Serializable> config = dummyRowFunction.getConfig();

    assertEquals( metricsAccumulator, config.get( DummyRowFunction.METRICS_ACCUM ) );
  }
}
