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

package com.pentaho.di.engine.spark.util;

import com.pentaho.di.engine.spark.api.Field;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.hamcrest.core.IsEqual;
import org.junit.Assert;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaBigNumber;
import org.pentaho.di.core.row.value.ValueMetaBinary;
import org.pentaho.di.core.row.value.ValueMetaBoolean;
import org.pentaho.di.core.row.value.ValueMetaDate;
import org.pentaho.di.core.row.value.ValueMetaInteger;
import org.pentaho.di.core.row.value.ValueMetaInternetAddress;
import org.pentaho.di.core.row.value.ValueMetaNumber;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.di.core.row.value.ValueMetaTimestamp;
import org.pentaho.di.core.row.value.timestamp.SimpleTimestampFormat;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.sql.Timestamp;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Date;
import java.util.List;

import static com.pentaho.di.engine.spark.api.Field.builder;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.pentaho.di.core.row.ValueMetaInterface.TYPE_DATE;
import static org.pentaho.di.core.row.ValueMetaInterface.TYPE_INET;
import static org.pentaho.di.core.row.ValueMetaInterface.TYPE_TIMESTAMP;

@RunWith( MockitoJUnitRunner.class )
public class StructTypeMapperTest {

  @Test
  public void testCreateStructFromRowMeta() throws Exception {
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta( new ValueMetaString( "a" ) );
    rowMeta.addValueMeta( new ValueMetaNumber( "b" ) );
    rowMeta.addValueMeta( new ValueMetaBigNumber( "c" ) );
    rowMeta.addValueMeta( new ValueMetaDate( "d" ) );
    rowMeta.addValueMeta( new ValueMetaTimestamp( "e" ) );
    StructType structType = new StructTypeMapper( rowMeta ).schema();
    StructField[] fields = structType.fields();
    assertEquals( 5, fields.length );
    assertEquals( "a", fields[ 0 ].name() );
    assertEquals( "b", fields[ 1 ].name() );
    assertEquals( "c", fields[ 2 ].name() );
    assertEquals( "d", fields[ 3 ].name() );
    assertEquals( "e", fields[ 4 ].name() );
    assertEquals( DataTypes.StringType, fields[ 0 ].dataType() );
    assertEquals( DataTypes.DoubleType, fields[ 1 ].dataType() );
    Assert.assertEquals( StructTypeMapper.DEFAULT_DECIMAL_TYPE, fields[ 2 ].dataType() );
    assertEquals( DataTypes.TimestampType, fields[ 3 ].dataType() );
    assertEquals( DataTypes.TimestampType, fields[ 4 ].dataType() );
    StructField[] readFields = new StructTypeMapper( rowMeta ).schemaForRead().fields();
    assertEquals( DataTypes.StringType, readFields[ 3 ].dataType() );
    assertEquals( DataTypes.StringType, readFields[ 4 ].dataType() );
  }

  @Test
  public void testBigNumberConversion() {
    RowMeta rowMeta = new RowMeta();
    //If the user set the length and precision on PDI we use those values;
    ValueMetaBigNumber vMetaBigNumberLengthPrincipal = new ValueMetaBigNumber( "bigNumberLengthPrincipal" );
    vMetaBigNumberLengthPrincipal.setLength( 20 );
    vMetaBigNumberLengthPrincipal.setPrecision( 10 );
    rowMeta.addValueMeta( vMetaBigNumberLengthPrincipal );

    //If the user set the length and don't set the precision then use the length and set the precision to 0
    ValueMetaBigNumber vMetaBigNumberLength = new ValueMetaBigNumber( "bigNumberLength" );
    vMetaBigNumberLength.setLength( 20 );
    rowMeta.addValueMeta( vMetaBigNumberLength );

    //If the user set only the precision, ignore and use the default values;
    ValueMetaBigNumber bigNumberPrincipal = new ValueMetaBigNumber( "bigNumberPrincipal" );
    bigNumberPrincipal.setPrecision( 10 );
    rowMeta.addValueMeta( bigNumberPrincipal );

    //If the user doesn't set the length neither the precision use default values;
    ValueMetaBigNumber vMetaBigNumberDefault = new ValueMetaBigNumber( "vMetaBigNumberDefault" );
    rowMeta.addValueMeta( vMetaBigNumberDefault );

    //If the user set the length and set the precision bigger that length, set precision = length and use this values
    ValueMetaBigNumber bigNumberLengthPrincipalBig = new ValueMetaBigNumber( "bigNumberLengthPrincipalBig" );
    bigNumberLengthPrincipalBig.setLength( 20 );
    bigNumberLengthPrincipalBig.setPrecision( 30 );
    rowMeta.addValueMeta( bigNumberLengthPrincipalBig );

    //If the user set the length and precision with same values on PDI we use those values;
    ValueMetaBigNumber bigNumberLengthEqualPrincipal = new ValueMetaBigNumber( "bigNumberLengthEqualPrincipal" );
    bigNumberLengthEqualPrincipal.setLength( 20 );
    bigNumberLengthEqualPrincipal.setPrecision( 20 );
    rowMeta.addValueMeta( bigNumberLengthEqualPrincipal );

    StructType structType = new StructTypeMapper( rowMeta ).schema();
    StructField[] fields = structType.fields();
    assertEquals( DataTypes.createDecimalType( 20, 10 ), fields[ 0 ].dataType() );
    assertEquals( DataTypes.createDecimalType( 20, 0 ), fields[ 1 ].dataType() );
    Assert.assertEquals( StructTypeMapper.DEFAULT_DECIMAL_TYPE, fields[ 2 ].dataType() );
    Assert.assertEquals( StructTypeMapper.DEFAULT_DECIMAL_TYPE, fields[ 3 ].dataType() );
    assertEquals( DataTypes.createDecimalType( 20, 20 ), fields[ 4 ].dataType() );
    assertEquals( DataTypes.createDecimalType( 20, 20 ), fields[ 5 ].dataType() );
  }

  @Test
  public void testSchemaCreation() {
    RowMeta rowMeta = getTestRowMeta();
    StructType structType = new StructTypeMapper( rowMeta ).schema();
    assertThat( structType.length(), IsEqual.equalTo( 9 ) );
    assertThat( structType.treeString(), IsEqual.equalTo(
      "root\n"
        + " |-- str: string (nullable = true)\n"
        + " |-- bignum: decimal(18,4) (nullable = true)\n"
        + " |-- date: timestamp (nullable = true)\n"
        + " |-- num: double (nullable = true)\n"
        + " |-- timestamp: timestamp (nullable = true)\n"
        + " |-- bool: boolean (nullable = true)\n"
        + " |-- binary: binary (nullable = true)\n"
        + " |-- int: long (nullable = true)\n"
        + " |-- inetaddress: binary (nullable = true)\n"
    ) );
  }

  @Test
  public void testSchemaForReadCreation() {
    // tests the schema used for XXXInput type operations
    RowMeta rowMeta = getTestRowMeta();
    StructType structType = new StructTypeMapper( rowMeta ).schemaForRead();
    assertThat( structType.length(), IsEqual.equalTo( 9 ) );
    // should treat date and timestamp as strings
    assertThat( structType.treeString(), IsEqual.equalTo(
      "root\n"
        + " |-- str: string (nullable = true)\n"
        + " |-- bignum: decimal(18,4) (nullable = true)\n"
        + " |-- date: string (nullable = true)\n"
        + " |-- num: double (nullable = true)\n"
        + " |-- timestamp: string (nullable = true)\n"
        + " |-- bool: boolean (nullable = true)\n"
        + " |-- binary: binary (nullable = true)\n"
        + " |-- int: long (nullable = true)\n"
        + " |-- inetaddress: binary (nullable = true)\n"
    ) );
  }

  @Test
  public void valuesMappedTOSparkSQL() throws ParseException, UnknownHostException {
    // validates objects can be correctly mapped TO corresponding spark sql types
    Object[] vals = getTestArrayTO();

    final RowMeta testRowMeta = getTestRowMeta();
    Object[] converted = new StructTypeMapper( testRowMeta ).mapValuesTo( vals );

    final List<ValueMetaInterface> valueMetaList = testRowMeta.getValueMetaList();
    for ( int i = 0; i < testRowMeta.size(); i++ ) {
      switch ( valueMetaList.get( i ).getType() ) {
        case TYPE_INET:
          assertThat( converted[ i ], equalTo( new byte[] { 127, 0, 0, 1 } ) );
          break;
        case TYPE_DATE:
          assertThat( converted[ i ], instanceOf( Timestamp.class ) );
          break;
        case TYPE_TIMESTAMP:
          assertThat( converted[ i ], instanceOf( Timestamp.class ) );
          break;
        default:
          assertThat( converted[ i ], equalTo( vals[ i ] ) );
      }
    }
  }

  @Test
  public void valuesMappedFROMSparkSQL() throws ParseException, UnknownHostException {
    // validates objects can be correctly mapped from corresponding spark sql types
    // to types for kettle
    Object[] vals = getTestArrayFROM();

    final RowMeta testRowMeta = getTestRowMeta();
    final StructTypeMapper structTypeMapper = new StructTypeMapper( testRowMeta );

    Object[] converted = structTypeMapper.mapValuesFrom( structTypeMapper.schema(), vals );
    Object[] expected = getTestArrayTO();


    assertThat( converted, equalTo( expected ) );
  }

  @Test
  public void roundTrip() throws ParseException, UnknownHostException {
    final StructTypeMapper structTypeMapper = new StructTypeMapper( getTestRowMeta() );

    final Object[] startingObjectArray = getTestArrayTO();
    Object[] actual =
      structTypeMapper.mapValuesFrom( structTypeMapper.schema(), structTypeMapper.mapValuesTo( startingObjectArray ) );
    assertThat(
      actual,
      equalTo( startingObjectArray ) );
  }

  @Test
  public void BigNumberToIntegerTest() {
    // Metadata
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta( new ValueMetaInteger( "rightSize" ) );
    rowMeta.addValueMeta( new ValueMetaInteger( "overFlow" ) );

    // Data
    long intV = 123456789012345678l;
    double bdV = 12345678901234567890.0;
    // Simulate bigint being returned from sql statement
    BigDecimal rightSize = new BigDecimal( intV ).setScale( 0, RoundingMode.HALF_UP );
    BigDecimal overFlow = new BigDecimal( bdV ).setScale( 0, RoundingMode.HALF_UP );
    Object[] inputRow = { rightSize, overFlow };

    Object[] expectedRow = { intV, overFlow };

    final StructTypeMapper structTypeMapper = new StructTypeMapper( rowMeta );
    Object[] convertedRow = structTypeMapper.mapValuesFrom( structTypeMapper.schema(), inputRow );

    assertThat( convertedRow, equalTo( expectedRow ) );
  }

  @Test
  public void upCast() throws ParseException, UnknownHostException {
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta( new ValueMetaInteger( "TINYINT_TO_TYPE_INTEGER" ) );
    rowMeta.addValueMeta( new ValueMetaInteger( "SMALLINT_TO_TYPE_INTEGER" ) );
    rowMeta.addValueMeta( new ValueMetaInteger( "INT_TO_TYPE_INTEGER" ) );
    rowMeta.addValueMeta( new ValueMetaInteger( "BIGINT_TO_TYPE_INTEGER" ) );
    // Simulates jdbc signed support missing or false
    rowMeta.addValueMeta( new ValueMetaInteger( "BIGINT_SIGNED_FALSE_TO_TYPE_INTEGER" ) );
    rowMeta.addValueMeta( new ValueMetaNumber( "FLOAT_TO_TYPE_NUMBER" ) );
    rowMeta.addValueMeta( new ValueMetaNumber( "DOUBLE_TO_TYPE_NUMBER" ) );

    byte b = 0x01;
    Byte tinyInt = new Byte( b );
    short s = 2;
    Short smallInt = new Short( s );
    Integer intV = new Integer( 3 );
    Long bigintV = new Long( 4 );
    double bdV = 12345678901234567890.0;
    BigDecimal bigintFalseSignV = new BigDecimal( bdV ).setScale( 0, RoundingMode.HALF_UP );
    Float floatV = new Float( 6.6 );
    Double doubleV = new Double( 7.7 );
    // Spark SQL NUMERIC types
    Object[] inputRow = { tinyInt, smallInt, intV, bigintV, bigintFalseSignV, floatV, doubleV };
    // Note all the int types are upcast to long and decimal types upcast to double.
    Object[] expectedRow = { 1l, 2l, 3l, 4l, bigintFalseSignV, 6.6d, 7.7d };

    final StructTypeMapper structTypeMapper = new StructTypeMapper( rowMeta );
    Object[] convertedRow = structTypeMapper.mapValuesFrom( structTypeMapper.schema(), inputRow );
    assertThat( convertedRow, equalTo( expectedRow ) );
  }

  // This test does not make sense since any integer needs to be upcast to long support the the PDI
  // interface.  So an Integer going in get converted to Long going out.
  // See getString in ValueMetaBase: https://github
  // .com/pentaho/pentaho-kettle/blob/master/core/src/main/java/org/pentaho/di/core/row/value/ValueMetaBase.java#L1834
  //
  // Also certain JDBC drivers support
  // issigned and some do not. The ones that do not cast the bigint to BigDecimal so not to lose information.
  //  https://github.com/pentaho/pentaho-kettle/blob/master/core/src/main/java/org/pentaho/di/core/row/value
  // /ValueMetaBase.java#L4718
  @Ignore
  public void inputRowsDifferFromOutputRows() throws ParseException, UnknownHostException {
    Object[] to = getTestArrayTO();
    Object[] from = getTestArrayFROM();
    runDifferentOutputTest( getTestArrayTO(), getTestArrayFROM() );
    runDifferentOutputTest( getTestArrayFROM(), getTestArrayTO() );
  }

  @Test
  public void testParseTimestampWithNanoseconds() {

    String valueToTest = "9999-12-31 23:59:59.999999999";
    SimpleTimestampFormat timestampFormat = new SimpleTimestampFormat( "yyyy-MM-dd HH:mm:ss.SSSSSSSSS" );
    Field testField = builder().name( "testField" ).type( TYPE_TIMESTAMP ).dateFormat( timestampFormat ).build();

    Timestamp resultTimestamp = new StructTypeMapper().parseTimestamp( valueToTest, testField );

    assertNotNull( resultTimestamp );
    assertEquals( 999999999, resultTimestamp.getNanos() );
  }

  @Test
  public void testTypeToKettleCompatible_DateTypes() {
    LocalDate localDate = LocalDate.of( 9999, 12, 31 );
    LocalDateTime dateTime = localDate.atTime( 23, 59, 59 );
    Date expectedDate = Date.from( dateTime.atZone( ZoneId.systemDefault() ).toInstant() );
    String valueToTest = "9999-12-31 23:59:59";
    SimpleDateFormat dateFormat = new SimpleDateFormat( "yyyy-MM-dd HH:mm:ss" );
    Field dateField = builder().name( "dateField" ).type( TYPE_DATE ).dateFormat( dateFormat ).build();

    Date resultDate = (Date) new StructTypeMapper().typeToKettleCompatible( valueToTest, DataTypes.StringType, dateField );

    assertNotNull( resultDate );
    assertEquals( expectedDate, resultDate );

    resultDate = (Date) new StructTypeMapper().typeToKettleCompatible( expectedDate, DataTypes.DateType, dateField );

    assertNotNull( resultDate );
    assertEquals( expectedDate, resultDate );

    resultDate = (Date) new StructTypeMapper().typeToKettleCompatible( expectedDate, DataTypes.TimestampType, dateField );

    assertNotNull( resultDate );
    assertEquals( expectedDate, resultDate );
  }

  private void runDifferentOutputTest( Object[] inputData, Object[] expected ) {
    RowMeta inputRowMeta = getTestRowMeta();
    // outputRowMeta has just 4 fields corresponding to the indexes in the assertion below.
    RowMeta outputRowMeta = getOutputRowData();

    StructTypeMapper mapper = new StructTypeMapper( inputRowMeta, outputRowMeta );
    assertThat(
      mapper.mapValuesTo( inputData ),
      equalTo(
        new Object[] {
          expected[ 2 ], expected[ 0 ],
          expected[ 7 ], expected[ 1 ]

        } ) );
  }


  private Object[] getTestArrayTO() throws ParseException, UnknownHostException {

    Timestamp dateFieldAsTimestamp = new Timestamp(
      new SimpleDateFormat( "mm-dd-yyyy" ).parse( "01-01-2001" ).getTime() );
    Timestamp timestamp = new Timestamp(
      new SimpleDateFormat( "mm-dd-yyyy" ).parse( "01-01-2001" ).getTime() );
    InetAddress address = InetAddress.getByAddress( new byte[] { 127, 0, 0, 1 } );
    BigDecimal bd =
      new BigDecimal( 1234.0, new MathContext( 5, RoundingMode.HALF_UP ) ).setScale( 1 );
    return new Object[] {
      "string", bd, dateFieldAsTimestamp, 123.0d, timestamp, true, new byte[] { 1, 2, 3 }, 1234l,
      address
    };
  }

  private Object[] getTestArrayFROM() throws ParseException, UnknownHostException {
    Timestamp dateFieldAsTimestamp = new Timestamp(
      new SimpleDateFormat( "mm-dd-yyyy" ).parse( "01-01-2001" ).getTime() );
    Timestamp timestamp = new Timestamp(
      new SimpleDateFormat( "mm-dd-yyyy" ).parse( "01-01-2001" ).getTime() );
    byte[] address = new byte[] { 127, 0, 0, 1 };
    return new Object[] {
      "string", 1234.0d, dateFieldAsTimestamp, 123, timestamp, true, new byte[] { 1, 2, 3 }, 1234l,
      address
    };
  }

  private RowMeta getTestRowMeta() {
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta( new ValueMetaString( "str" ) );
    rowMeta.addValueMeta( new ValueMetaBigNumber( "bignum" ) );
    rowMeta.addValueMeta( new ValueMetaDate( "date" ) );
    rowMeta.addValueMeta( new ValueMetaNumber( "num" ) );
    rowMeta.addValueMeta( new ValueMetaTimestamp( "timestamp" ) );
    rowMeta.addValueMeta( new ValueMetaBoolean( "bool" ) );
    rowMeta.addValueMeta( new ValueMetaBinary( "binary" ) );
    ValueMetaInteger vmi = new ValueMetaInteger( ( "int" ) );
    //vmi.setOriginalSigned( true );
    rowMeta.addValueMeta( vmi );
    rowMeta.addValueMeta( new ValueMetaInternetAddress( "inetaddress" ) );
    return rowMeta;
  }

  private RowMeta getOutputRowData() {
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta( new ValueMetaDate( "date" ) );
    rowMeta.addValueMeta( new ValueMetaString( "str" ) );
    rowMeta.addValueMeta( new ValueMetaInteger( "int" ) );
    rowMeta.addValueMeta( new ValueMetaBigNumber( "bignum" ) );
    return rowMeta;

  }

}
