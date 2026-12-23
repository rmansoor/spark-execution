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

import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.trans.step.kinesis.KinesisConsumerMeta;
import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.streaming.DStreamGraph;
import org.apache.spark.streaming.StreamingContext;
import org.apache.spark.streaming.StreamingContextState;
import org.apache.spark.streaming.api.java.JavaInputDStream;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.apache.spark.streaming.kinesis.KinesisInputDStream;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.engine.model.Transformation;
import org.pentaho.di.trans.step.StepMeta;

import java.util.HashMap;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.when;
import static org.pentaho.di.core.row.ValueMetaInterface.getTypeCode;

@RunWith( MockitoJUnitRunner.class )
public class KinesisSparkOperationTest {
  @Mock JavaSparkContext javaSparkContext;
  @Mock SparkEngineContext executionContext;
  @Mock JavaStreamingContext javaStreamingContext;
  @Mock StreamingContext streamingContext;
  @Mock SparkContext sparkContext;
  @Mock SparkConf sparkConf;

  @Test
  public void buildsStreamFromMeta() {
    KinesisConsumerMeta kinesisConsumerMeta = new KinesisConsumerMeta();
    kinesisConsumerMeta.streamName = "otterCreek";
    kinesisConsumerMeta.applicationName = "PentahoTest";
    kinesisConsumerMeta.kinesisMeta.region = "us-east-1";
    kinesisConsumerMeta.messageDataType = ValueMetaInterface.getTypeDescription( ValueMetaInterface.TYPE_STRING );
    kinesisConsumerMeta.setBatchDuration( "10000" );
    Transformation transformation = new Transformation( "test" );
    transformation.setConfig( "SubTransformations", new HashMap<>() );
    when( javaStreamingContext.ssc() ).thenReturn( streamingContext );
    when( streamingContext.sc() ).thenReturn( sparkContext );
    when( streamingContext.getState() ).thenReturn( StreamingContextState.INITIALIZED );
    when( streamingContext.graph() ).thenReturn( new DStreamGraph() );
    when( streamingContext.conf() ).thenReturn( sparkConf );

    KinesisSparkOperation kinesisSparkOperation =
      new KinesisSparkOperation(
        new Operation( "kinesisOp", transformation ),
        transformation,
        new StepMeta( "Kinesis Consumer", kinesisConsumerMeta ),
        javaSparkContext,
        executionContext );
    kinesisSparkOperation.setJavaStreamingContext( javaStreamingContext );
    JavaInputDStream javaInputDStream = kinesisSparkOperation.buildStream();
    KinesisInputDStream dstream = (KinesisInputDStream) javaInputDStream.dstream();
    assertEquals( kinesisConsumerMeta.streamName, dstream.streamName() );
    assertEquals( kinesisConsumerMeta.applicationName, dstream.checkpointAppName() );
    assertEquals( kinesisConsumerMeta.kinesisMeta.region, dstream.regionName() );
    assertEquals( getTypeCode( kinesisConsumerMeta.messageDataType ),
      kinesisSparkOperation.messageHandler.messageDataType );
  }
}
