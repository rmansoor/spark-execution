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
import com.pentaho.di.engine.spark.impl.SparkEngine;
import org.pentaho.di.core.row.ValueMetaInterface;
import scala.runtime.AbstractFunction1;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;

import static org.pentaho.di.i18n.BaseMessages.getString;

public class KinesisMessageHandler extends AbstractFunction1<Record, Object[]> implements Serializable {
  private static final Class<?> PKG = SparkEngine.class;
  public final int messageDataType;

  public KinesisMessageHandler( int messageDataType ) {
    this.messageDataType = messageDataType;
  }

  @Override public Object[] apply( Record record ) {
    return new Object[] {
      messageDataType == ValueMetaInterface.TYPE_STRING ? readString( record ) : readBytes( record ),
      record.getPartitionKey(),
      record.getSequenceNumber(),
      -1L, //subsequence number not available from Record
      getString( PKG, "SparkOps.KinesisConsumer.ShardUnavailable" ) //shard id not available from Record
    };
  }

  private String readString( Record record ) {
    return StandardCharsets.UTF_8.decode( record.getData() ).toString();
  }

  private byte[] readBytes( Record record ) {
    record.getData().rewind();
    byte[] data = new byte[ record.getData().remaining() ];
    record.getData().get( data );
    return data;
  }
}
