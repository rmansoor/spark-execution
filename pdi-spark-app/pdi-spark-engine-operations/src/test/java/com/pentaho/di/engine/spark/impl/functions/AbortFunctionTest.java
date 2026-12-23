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
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.engine.spark.util.SerializableStepMeta;
import org.apache.spark.sql.Row;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.logging.KettleLogStore;
import org.pentaho.di.trans.step.StepMeta;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class AbortFunctionTest {

  @Mock FunctionLogger logger;
  @Mock StepMeta stepMeta;
  @Mock Subscriber subscriber;
  @Mock MetricsAccumulator metricsAccumulator;
  @Mock Row row;
  boolean logRows;

  AbortFunction abortFunction;

  @Before public void before() {
    when( subscriber.getMetricsAccumulator() ).thenReturn( metricsAccumulator );
  }

  @Test public void callWithLogRowsFalseDoesntLogRows() {
    abortFunction = new AbortFunction( null, stepMeta, subscriber, false, logger );
    abortFunction.call( row );
    verifyNoMoreInteractions( logger );
    verify( metricsAccumulator, times( 1 ) ).addRowIn();
    verify( metricsAccumulator, times( 1 ) ).addRowOut();
  }

  @Test public void callWithLogRowsTrueLogsRows() {
    abortFunction = new AbortFunction( null, stepMeta, subscriber, true, logger );
    abortFunction.call( row );
    verify( logger, times( 1 ) ).basic( any() );
    verify( metricsAccumulator, times( 1 ) ).addRowIn();
    verify( metricsAccumulator, times( 1 ) ).addRowOut();
  }

  @Test public void configTest() {
    abortFunction = new AbortFunction( null, stepMeta, subscriber, true, logger );
    Map<String, Serializable> config = abortFunction.getConfig();

    // create a second abortFunction with different values.
    StepMeta stepMeta2 = mock( StepMeta.class );
    AbortFunction abortFunction2 = new AbortFunction( null, stepMeta2, subscriber, false );
    //set its config to the first functions values.

    config.keySet().forEach( key ->
      abortFunction2.setConfig( key, config.get( key ) ) );

    Map<String, Serializable> config2 = abortFunction2.getConfig();
    // compare stepMeta directly (SerializableStepMeta does't implement equals)
    assertThat( stepMeta,
      equalTo( ( (SerializableStepMeta) config2.get( "AbortFunction-stepMeta" ) ).getStepMeta() ) );

    // remove the stepMeta, then compare everything else.
    Map tempConfig = new HashMap<>( config );
    Map tempConfig2 = new HashMap<>( config2 );
    tempConfig.remove( "AbortFunction-stepMeta" );
    tempConfig2.remove( "AbortFunction-stepMeta" );
    assertThat( tempConfig, equalTo( tempConfig2 ) );
  }
}
