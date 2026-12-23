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

import com.google.common.collect.ImmutableList;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.spi.RowUtil;
import org.apache.spark.sql.Row;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.logging.KettleLogStore;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.logging.LogChannelInterfaceFactory;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.step.mqtt.MQTTConsumerMeta;
import scala.Tuple2;

import java.util.Iterator;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

@RunWith( MockitoJUnitRunner.class )
public class TupleToKettleRowFunctionTest extends BaseSparkTest {
  private LogChannelInterfaceFactory oldLogChannelInterfaceFactory;

  @Mock private MetricsAccumulator metricsAccumulator;

  @Before
  public void setUp() {
    LogChannelInterfaceFactory logChannelInterfaceFactory = mock( LogChannelInterfaceFactory.class );
    LogChannelInterface logChannelInterface = mock( LogChannelInterface.class );
    oldLogChannelInterfaceFactory = KettleLogStore.getLogChannelInterfaceFactory();
    KettleLogStore.setLogChannelInterfaceFactory( logChannelInterfaceFactory );
  }

  @After
  public void tearDown() {
    KettleLogStore.setLogChannelInterfaceFactory( oldLogChannelInterfaceFactory );
  }

  @Test
  public void testConvertStringToKettleRow() throws Exception {
    runConvertTest( "adsf" );
  }

  @Test
  public void testConvertBinaryToKettleRow() throws Exception {
    runConvertTest( "blah".getBytes( UTF_8 ) );
  }

  private void runConvertTest( Object value ) throws Exception {
    TransMeta transMeta = new TransMeta();
    MQTTConsumerMeta consumerMeta = new MQTTConsumerMeta();

    StepMeta stepMeta = new StepMeta();
    stepMeta.setName( "myStepMeta" );
    stepMeta.setStepMetaInterface( consumerMeta );
    stepMeta.setParentTransMeta( transMeta );
    TupleToKettleRowFunction function = new TupleToKettleRowFunction( null, stepMeta, metricsAccumulator );

    String topicName = "/sensors";

    Iterator<Row> kettleRowIter = function.call(
      ImmutableList.of( new Tuple2<>( topicName, value ) ).iterator() );
    Row kettleRow = kettleRowIter.next();
    assertEquals( value, RowUtil.getObjects( kettleRow )[ 0 ] );
    assertEquals( topicName, RowUtil.getObjects( kettleRow )[ 1 ] );
    verify( metricsAccumulator ).addRowIn();
  }
}
