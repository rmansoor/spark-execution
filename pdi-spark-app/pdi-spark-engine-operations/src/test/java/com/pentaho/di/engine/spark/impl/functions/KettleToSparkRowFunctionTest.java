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

import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.spi.KettleRow;
import org.apache.spark.sql.Row;
import org.junit.Test;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaDate;
import org.pentaho.di.core.row.value.ValueMetaInternetAddress;

import java.net.InetAddress;
import java.util.Date;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.mockito.Mockito.mock;

public class KettleToSparkRowFunctionTest extends BaseSparkTest {
  @Test
  public void testConvertToSparkRow() throws Exception {
    RowMetaInterface testRowMeta = getTestRowMeta();
    testRowMeta.addValueMeta( new ValueMetaDate( "dt" ) );
    KettleToSparkRowFunction function =
      new KettleToSparkRowFunction( null, testRowMeta, mock( MetricsAccumulator.class ) );
    Date date = new Date( 356054400000L );
    Row sparkRow = function.call(
      new KettleRow( testRowMeta, new Object[] { "bar", 5, false, date } ) );
    assertEquals( "bar", sparkRow.get( 0 ) );
    assertEquals( 5, sparkRow.get( 1 ) );
    assertEquals( false, sparkRow.get( 2 ) );
    assertEquals( new java.sql.Date( date.getTime() ), sparkRow.get( 3 ) );
  }

  @Test
  public void testConvertInetToSparkRow() throws Exception {
    RowMetaInterface testRowMeta = new RowMeta();
    testRowMeta.addValueMeta( new ValueMetaInternetAddress( "Address" ) );
    byte[] address = new byte[] { (byte) 127, (byte) 0, (byte) 0, (byte) 1 };

    KettleToSparkRowFunction function =
      new KettleToSparkRowFunction( null, testRowMeta, mock( MetricsAccumulator.class ) );
    Row sparkRow = function.call(
      new KettleRow( testRowMeta, new Object[] { InetAddress.getByAddress( "localhost", address ) } ) );
    assertArrayEquals( address, (byte[]) sparkRow.get( 0 ) );

    function = new KettleToSparkRowFunction( null, testRowMeta, mock( MetricsAccumulator.class ) );
    sparkRow = function.call(
      new KettleRow( testRowMeta, new Object[] { InetAddress.getByName( "127.0.0.1" ) } ) );
    assertArrayEquals( address, (byte[]) sparkRow.get( 0 ) );

    function = new KettleToSparkRowFunction( null, testRowMeta, mock( MetricsAccumulator.class ) );
    sparkRow = function.call(
      new KettleRow( testRowMeta,
        new Object[] { InetAddress.getByAddress( new byte[] { (byte) 127, (byte) 0, (byte) 0, (byte) 1 } ) } ) );
    assertArrayEquals( address, (byte[]) sparkRow.get( 0 ) );

    function = new KettleToSparkRowFunction( null, testRowMeta, mock( MetricsAccumulator.class ) );
    sparkRow = function.call(
      new KettleRow( testRowMeta, new Object[] { null } ) );
    assertNull( sparkRow.get( 0 ) );
  }
}
