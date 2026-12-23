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

package com.pentaho.di.engine.spark.daemon.validation;

import com.pentaho.di.engine.spark.daemon.config.MessageLoader;

public enum ByteUnit {
  BYTE( 1L ),
  KIB( 1024L ),
  MIB( (long) Math.pow( 1024L, 2L ) ),
  GIB( (long) Math.pow( 1024L, 3L ) ),
  TIB( (long) Math.pow( 1024L, 4L ) ),
  PIB( (long) Math.pow( 1024L, 5L ) );

  private static final MessageLoader MESSAGES_LOADER = new MessageLoader( ByteUnit.class );

  private static final String MSG_CONVERSION_EXCEEDS_LONG = "ByteUnit.Conversion_Exceeds_LongMaxValue";
  private final long multiplier;

  ByteUnit( long multiplier ) {
    this.multiplier = multiplier;
  }

  // (1, MiB) = 1024k
  public long convertFrom( long d, ByteUnit u ) {
    return u.convertTo( d, this );
  }

  public long convertTo( long d, ByteUnit u ) {
    if ( multiplier > u.multiplier ) {
      long ratio = multiplier / u.multiplier;
      if ( Long.MAX_VALUE / ratio < d ) {
        throw new IllegalArgumentException( MESSAGES_LOADER.get( MSG_CONVERSION_EXCEEDS_LONG, d, name() ) );
      }
      return d * ratio;
    } else {
      return d / ( u.multiplier / multiplier );
    }
  }
}
