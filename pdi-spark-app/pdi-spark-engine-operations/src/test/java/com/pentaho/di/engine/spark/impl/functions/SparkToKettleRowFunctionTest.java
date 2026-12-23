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
import com.pentaho.di.engine.spark.api.SparkMapFunctionException;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.spi.RowUtil;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaDate;
import org.pentaho.di.core.row.value.ValueMetaInternetAddress;
import org.pentaho.di.core.row.value.ValueMetaTimestamp;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import java.net.InetAddress;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Date;
import java.util.Iterator;
import java.util.List;
import java.util.UUID;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class SparkToKettleRowFunctionTest extends BaseSparkTest {
  @Mock MetricsAccumulator metricsAccumulator;

  @Test
  public void testConvertAcceptsFunctionsPerType() throws Exception {

    TransMeta transMeta = mock( TransMeta.class );
    StepMeta stepMeta = new StepMeta();
    stepMeta.setParentTransMeta( transMeta );
    stepMeta.setName( "myStepMeta" );
    RowMetaInterface testRowMeta = getTestRowMeta();
    ValueMetaDate valueMetaDate = new ValueMetaDate( "dt" );
    valueMetaDate.setConversionMask( "MM-dd-yyyy" );
    testRowMeta.addValueMeta( valueMetaDate );
    ValueMetaTimestamp valueMetaTimestamp = new ValueMetaTimestamp( "time" );
    valueMetaTimestamp.setConversionMask( "MM/dd/yyyy HH:mm:ss" );
    testRowMeta.addValueMeta( valueMetaTimestamp );
    when( transMeta.getStepFields( stepMeta ) ).thenReturn( testRowMeta );

    SparkToKettleRowFunction function = new SparkToKettleRowFunction( null, stepMeta, metricsAccumulator );

    Iterator<Row> rowIter = function.call(
      ImmutableList.<org.apache.spark.sql.Row>of(
        new GenericRowWithSchema( new Object[] { "foo", 4, true, "06-17-2017", "01/02/3333 12:24:36" },
          new StructTypeMapper( testRowMeta ).schemaForRead() ) ).iterator() );
    Row kettleRow2 = rowIter.next();
    assertEquals( "foo", RowUtil.getObjects( kettleRow2 )[ 0 ] );
    assertEquals( 4L, RowUtil.getObjects( kettleRow2 )[ 1 ] );
    assertEquals( true, RowUtil.getObjects( kettleRow2 )[ 2 ] );
    assertEquals( valueMetaDate.getDateFormat().parse( "06-17-2017" ), RowUtil.getObjects( kettleRow2 )[ 3 ] );
    assertEquals( valueMetaTimestamp.getDateFormat().parse( "01/02/3333 12:24:36" ),
      RowUtil.getObjects( kettleRow2 )[ 4 ] );
  }

  @Test
  public void testConvertToKettleRow() throws Exception {
    TransMeta transMeta = mock( TransMeta.class );
    StepMeta stepMeta = new StepMeta();
    stepMeta.setName( "myStepMeta" );
    stepMeta.setParentTransMeta( transMeta );
    RowMetaInterface testRowMeta = getTestRowMeta();
    ValueMetaDate valueMetaDate = new ValueMetaDate( "dt" );
    valueMetaDate.setConversionMask( "MM-dd-yyyy" );
    testRowMeta.addValueMeta( valueMetaDate );
    ValueMetaTimestamp valueMetaTimestamp = new ValueMetaTimestamp( "time" );
    valueMetaTimestamp.setConversionMask( "MM/dd/yyyy HH:mm:ss" );
    testRowMeta.addValueMeta( valueMetaTimestamp );
    when( transMeta.getStepFields( stepMeta ) ).thenReturn( testRowMeta );

    SparkToKettleRowFunction function =
      new SparkToKettleRowFunction( null, stepMeta, mock( MetricsAccumulator.class ) );
    Timestamp testTimestamp = new Timestamp( 356054499999L );
    Iterator<Row> kettleRowIter = function.call(
      ImmutableList.<org.apache.spark.sql.Row>of(
        new GenericRowWithSchema(
          new Object[] { "foo", 4, true, new java.sql.Timestamp( 356054400000L ), testTimestamp },
          new StructTypeMapper( testRowMeta ).schema() )
      ).iterator() );
    Row kettleRow = kettleRowIter.next();
    assertEquals( "foo", RowUtil.getObjects( kettleRow )[ 0 ] );
    // AEL Spark Application up casts all integers to long.
    assertEquals( 4L, RowUtil.getObjects( kettleRow )[ 1 ] );
    assertEquals( true, RowUtil.getObjects( kettleRow )[ 2 ] );
    assertEquals( new Date( 356054400000L ), RowUtil.getObjects( kettleRow )[ 3 ] );
    assertEquals( testTimestamp, RowUtil.getObjects( kettleRow )[ 4 ] );
  }

  @Test
  public void testConvertSparkRowToInetAddress() throws Exception {
    byte[] address = new byte[] { (byte) 127, (byte) 0, (byte) 0, (byte) 1 };

    TransMeta transMeta = mock( TransMeta.class );
    StepMeta stepMeta = new StepMeta();
    stepMeta.setName( "inetStepMeta" );
    stepMeta.setParentTransMeta( transMeta );
    RowMetaInterface testRowMeta = new RowMeta();
    testRowMeta.addValueMeta( new ValueMetaInternetAddress( "inet" ) );
    testRowMeta.addValueMeta( new ValueMetaInternetAddress( "inetNull" ) );
    when( transMeta.getStepFields( stepMeta ) ).thenReturn( testRowMeta );

    SparkToKettleRowFunction function =
      new SparkToKettleRowFunction( null, stepMeta, mock( MetricsAccumulator.class ) );
    Iterator<Row> kettleRowIter = function.call(
      ImmutableList.<org.apache.spark.sql.Row>of(
        new GenericRowWithSchema( new Object[] { address, null },
          new StructTypeMapper( testRowMeta ).schema() )
      ).iterator() );
    Row kettleRow = kettleRowIter.next();
    assertEquals( InetAddress.getByAddress( address ), RowUtil.getObjects( kettleRow )[ 0 ] );
    assertNull( RowUtil.getObjects( kettleRow )[ 1 ] );
  }

  @Test
  public void testConvertSparkRowToInetAddressException() throws Exception {
    byte[] address = new byte[] { (byte) 127, (byte) 0, (byte) 0, (byte) 1 };

    TransMeta transMeta = mock( TransMeta.class );
    StepMeta stepMeta = new StepMeta();
    stepMeta.setName( "inetStepMeta" );
    stepMeta.setParentTransMeta( transMeta );
    RowMetaInterface testRowMeta = new RowMeta();
    ValueMetaInternetAddress valueInet = new ValueMetaInternetAddress( "inet" );
    testRowMeta.addValueMeta( valueInet );
    when( transMeta.getStepFields( stepMeta ) ).thenReturn( testRowMeta );

    String operationUuid = UUID.randomUUID().toString();
    SparkToKettleRowFunction function =
      new SparkToKettleRowFunction( operationUuid, stepMeta, mock( MetricsAccumulator.class ) );

    //wrong filed type for getting the exception
    List<StructField> fields = new ArrayList<>();
    fields.add( DataTypes.createStructField( "inet", DataTypes.StringType, true ) );

    Iterator<Row> kettleRowIter = function.call(
      ImmutableList.<org.apache.spark.sql.Row>of(
        new GenericRowWithSchema( new Object[] { address },
          DataTypes.createStructType( fields ) )
      ).iterator() );

    try {
      kettleRowIter.next();
      fail( "Exception should be thrown" );
    } catch ( SparkMapFunctionException e ) {
      assertEquals( operationUuid, e.getUuid() );
      assertNotNull( e.getMessage() );
      assertTrue( e.getMessage().contains( operationUuid ) );
      assertTrue( e.getCause() instanceof RuntimeException );
      assertEquals(
        "Unexpected Spark SQL type (StringType) corresponding to Kettle type (Internet Address) for field (inet).",
        e.getCause().getMessage() );
    }
  }

  @Test
  public void testConvertSparkRowToInetWrongAddressException() throws Exception {
    //illegal address
    byte[] illegalAddress = new byte[] { (byte) 127 };

    TransMeta transMeta = mock( TransMeta.class );
    StepMeta stepMeta = new StepMeta();
    stepMeta.setName( "inetStepMeta" );
    stepMeta.setParentTransMeta( transMeta );
    RowMetaInterface testRowMeta = new RowMeta();
    ValueMetaInternetAddress valueInet = new ValueMetaInternetAddress( "inet" );
    testRowMeta.addValueMeta( valueInet );
    when( transMeta.getStepFields( stepMeta ) ).thenReturn( testRowMeta );

    String operationUuid = UUID.randomUUID().toString();
    SparkToKettleRowFunction function =
      new SparkToKettleRowFunction( operationUuid, stepMeta, mock( MetricsAccumulator.class ) );
    Iterator<Row> kettleRowIter = function.call(
      ImmutableList.<org.apache.spark.sql.Row>of(
        new GenericRowWithSchema( new Object[] { illegalAddress },
          new StructTypeMapper( testRowMeta ).schema() )
      ).iterator() );

    try {
      kettleRowIter.next();
      fail( "Exception should be thrown" );
    } catch ( SparkMapFunctionException e ) {
      assertEquals( operationUuid, e.getUuid() );
      assertNotNull( e.getMessage() );
      assertTrue( e.getMessage().contains( operationUuid ) );
      assertTrue( e.getCause() instanceof RuntimeException );
      assertEquals( "addr is of illegal length", e.getCause().getMessage() );
    }
  }
}
