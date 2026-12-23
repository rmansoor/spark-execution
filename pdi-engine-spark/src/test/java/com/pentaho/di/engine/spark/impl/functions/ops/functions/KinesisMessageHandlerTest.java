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

package com.pentaho.di.engine.spark.impl.functions.ops.functions;

import com.amazonaws.services.kinesis.model.Record;
import org.junit.Test;
import org.pentaho.di.core.row.ValueMetaInterface;

import java.nio.ByteBuffer;

import static org.junit.Assert.assertEquals;

public class KinesisMessageHandlerTest {
  @Test
  public void readStrings() {
    KinesisMessageHandler handler = new KinesisMessageHandler( ValueMetaInterface.TYPE_STRING );
    Record record = new Record();
    record.setData( ByteBuffer.wrap( "a message".getBytes() ) );
    record.setPartitionKey( "goldenKey" );
    record.setSequenceNumber( "12345" );
    Object[] row = handler.apply( record );
    assertEquals( "a message", row[ 0 ] );
    assertEquals( "goldenKey", row[ 1 ] );
    assertEquals( "12345", row[ 2 ] );
    assertEquals( -1L, row[ 3 ] );
    assertEquals( "Unavailable", row[ 4 ] );
  }

  @Test
  public void readBinary() {
    KinesisMessageHandler handler = new KinesisMessageHandler( ValueMetaInterface.TYPE_BINARY );
    Record record = new Record();
    record.setData( ByteBuffer.wrap( "byte message".getBytes() ) );
    Object[] row = handler.apply( record );
    assertEquals( "byte message", new String( (byte[]) row[ 0 ] ) );
  }
}
