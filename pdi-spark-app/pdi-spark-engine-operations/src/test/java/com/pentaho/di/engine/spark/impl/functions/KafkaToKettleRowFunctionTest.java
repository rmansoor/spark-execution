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
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.spark.sql.Row;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.big.data.kettle.plugins.kafka.KafkaConsumerInputMeta;
import org.pentaho.di.core.logging.KettleLogStore;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.logging.LogChannelInterfaceFactory;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import java.util.Iterator;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

@RunWith( MockitoJUnitRunner.class )
public class KafkaToKettleRowFunctionTest extends BaseSparkTest {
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
  public void testConvertToKettleRow() throws Exception {
    TransMeta transMeta = new TransMeta();
    KafkaConsumerInputMeta consumerInputMeta = new KafkaConsumerInputMeta();

    StepMeta stepMeta = new StepMeta();
    stepMeta.setName( "myStepMeta" );
    stepMeta.setStepMetaInterface( consumerInputMeta );
    stepMeta.setParentTransMeta( transMeta );
    stepMeta.setParentTransMeta( transMeta );
    KafkaToKettleRowFunction function = new KafkaToKettleRowFunction( null, stepMeta, metricsAccumulator );

    String topicName = "sensors";
    int partitionNumber = 2;
    int offsetNumber = 401;
    String key = "cpu1";
    Integer value = 54;

    @SuppressWarnings( "unchecked" )
    Iterator<Row> kettleRowIter = (Iterator<Row>) function.call(
      ImmutableList.<ConsumerRecord>of(
        new ConsumerRecord<Object, Object>( topicName, partitionNumber, offsetNumber, key, value )
      ).iterator() );
    Row kettleRow = kettleRowIter.next();
    assertEquals( 6, RowUtil.getObjects( kettleRow ).length );
    assertEquals( key, RowUtil.getObjects( kettleRow )[ 0 ] );
    assertEquals( value, RowUtil.getObjects( kettleRow )[ 1 ] );
    assertEquals( topicName, RowUtil.getObjects( kettleRow )[ 2 ] );
    assertEquals( 2L, RowUtil.getObjects( kettleRow )[ 3 ] );
    assertEquals( 401L, RowUtil.getObjects( kettleRow )[ 4 ] );
    assertEquals( -1L, RowUtil.getObjects( kettleRow )[ 5 ] );
    verify( metricsAccumulator ).addRowIn();
  }
}
