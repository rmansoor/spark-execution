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

package com.pentaho.di.engine.spark.spi;

import org.junit.Test;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.value.ValueMetaDate;
import org.pentaho.di.core.row.value.ValueMetaNumber;
import org.pentaho.di.core.row.value.ValueMetaString;

import java.time.Instant;
import java.util.Date;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

public class KettleRowTest {
  @Test
  public void testEquals() throws Exception {
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta( new ValueMetaString( "currency" ) );
    rowMeta.addValueMeta( new ValueMetaDate( "date" ) );
    rowMeta.addValueMeta( new ValueMetaNumber( "exchange" ) );
    KettleRow btc =
      new KettleRow( rowMeta,
        new Object[] { "btc", Date.from( Instant.ofEpochSecond( 1490722508L ) ), 1053.99, null } );
    KettleRow eth =
      new KettleRow( rowMeta,
        new Object[] { "eth", Date.from( Instant.ofEpochSecond( 1490722508L ) ), 49.9, null, null } );
    KettleRow eth2 =
      new KettleRow( rowMeta, new Object[] { "eth", Date.from( Instant.ofEpochSecond( 1490722508L ) ), 49.9 } );
    assertEquals( eth, eth2 );
    assertNotEquals( btc, eth );
  }
}
