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

package com.pentaho.di.engine.spark.impl.typehandling;

import com.pentaho.di.engine.spark.api.SparkDataType;
import org.junit.Assert;
import org.junit.Test;
import org.pentaho.di.core.row.ValueMetaInterface;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Date;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class OrcSpecTest {

  // ============ Tests for DataType.getDataType() ============
  @Test
  public void testGetDataTypeByIdNull() {
    OrcSpec.DataType dataType = OrcSpec.DataType.getDataType( 0 );
    assertEquals( OrcSpec.DataType.NULL, dataType );
    assertEquals( 0, dataType.getId() );
  }

  @Test
  public void testGetDataTypeByIdBoolean() {
    OrcSpec.DataType dataType = OrcSpec.DataType.getDataType( 1 );
    assertEquals( OrcSpec.DataType.BOOLEAN, dataType );
    assertEquals( 1, dataType.getId() );
  }

  @Test
  public void testGetDataTypeByIdString() {
    OrcSpec.DataType dataType = OrcSpec.DataType.getDataType( 10 );
    assertEquals( OrcSpec.DataType.STRING, dataType );
    assertEquals( 10, dataType.getId() );
  }

  @Test
  public void testGetDataTypeByIdTimestamp() {
    OrcSpec.DataType dataType = OrcSpec.DataType.getDataType( 13 );
    assertEquals( OrcSpec.DataType.TIMESTAMP, dataType );
    assertEquals( 13, dataType.getId() );
  }

  @Test
  public void testGetDataTypeByIdUnion() {
    OrcSpec.DataType dataType = OrcSpec.DataType.getDataType( 18 );
    assertEquals( OrcSpec.DataType.UNION, dataType );
    assertEquals( 18, dataType.getId() );
  }

  // ============ Tests for Primitive Types ============
  @Test
  public void testIsPrimitiveTypeBoolean() {
    assertTrue( OrcSpec.DataType.BOOLEAN.isPrimitiveType() );
  }

  @Test
  public void testIsPrimitiveTypeTinyInt() {
    assertTrue( OrcSpec.DataType.TINYINT.isPrimitiveType() );
  }

  @Test
  public void testIsPrimitiveTypeSmallInt() {
    assertTrue( OrcSpec.DataType.SMALLINT.isPrimitiveType() );
  }

  @Test
  public void testIsPrimitiveTypeInteger() {
    assertTrue( OrcSpec.DataType.INTEGER.isPrimitiveType() );
  }

  @Test
  public void testIsPrimitiveTypeBigInt() {
    assertTrue( OrcSpec.DataType.BIGINT.isPrimitiveType() );
  }

  @Test
  public void testIsPrimitiveTypeFloat() {
    assertTrue( OrcSpec.DataType.FLOAT.isPrimitiveType() );
  }

  @Test
  public void testIsPrimitiveTypeDouble() {
    assertTrue( OrcSpec.DataType.DOUBLE.isPrimitiveType() );
  }

  @Test
  public void testIsPrimitiveTypeDecimal() {
    assertTrue( OrcSpec.DataType.DECIMAL.isPrimitiveType() );
  }

  @Test
  public void testIsPrimitiveTypeString() {
    assertTrue( OrcSpec.DataType.STRING.isPrimitiveType() );
  }

  @Test
  public void testIsPrimitiveTypeTimestamp() {
    assertTrue( OrcSpec.DataType.TIMESTAMP.isPrimitiveType() );
  }

  @Test
  public void testIsPrimitiveTypeDate() {
    assertTrue( OrcSpec.DataType.DATE.isPrimitiveType() );
  }

  @Test
  public void testIsPrimitiveTypeBinary() {
    assertTrue( OrcSpec.DataType.BINARY.isPrimitiveType() );
  }

  @Test
  public void testIsPrimitiveTypeNull() {
    assertTrue( OrcSpec.DataType.NULL.isPrimitiveType() );
  }

  // ============ Tests for Complex (Non-Primitive) Types ============
  @Test
  public void testIsNotComplexTypeStruct() {
    // STRUCT has isPrimitive=true and logicalType=null, so isComplexType() returns false
    assertFalse( OrcSpec.DataType.STRUCT.isComplexType() );
  }

  @Test
  public void testIsNotComplexTypeList() {
    // LIST has isPrimitive=true and logicalType=null, so isComplexType() returns false
    assertFalse( OrcSpec.DataType.LIST.isComplexType() );
  }

  @Test
  public void testIsNotComplexTypeMap() {
    // MAP has isPrimitive=true and logicalType=null, so isComplexType() returns false
    assertFalse( OrcSpec.DataType.MAP.isComplexType() );
  }

  @Test
  public void testIsNotComplexTypeUnion() {
    // UNION has isPrimitive=true and logicalType=null, so isComplexType() returns false
    assertFalse( OrcSpec.DataType.UNION.isComplexType() );
  }

  @Test
  public void testIsNotComplexTypeString() {
    assertFalse( OrcSpec.DataType.STRING.isComplexType() );
  }

  @Test
  public void testIsNotComplexTypeInteger() {
    assertFalse( OrcSpec.DataType.INTEGER.isComplexType() );
  }

  // ============ Tests for Logical Types ============
  @Test
  public void testIsNotLogicalTypeChar() {
    // CHAR has logicalType=null, so isLogicalType() returns false
    assertFalse( OrcSpec.DataType.CHAR.isLogicalType() );
  }

  @Test
  public void testIsNotLogicalTypeVarChar() {
    // VARCHAR has logicalType=null, so isLogicalType() returns false
    assertFalse( OrcSpec.DataType.VARCHAR.isLogicalType() );
  }

  @Test
  public void testIsNotLogicalTypeString() {
    assertFalse( OrcSpec.DataType.STRING.isLogicalType() );
  }

  @Test
  public void testIsNotLogicalTypeStruct() {
    assertFalse( OrcSpec.DataType.STRUCT.isLogicalType() );
  }

  @Test
  public void testIsNotLogicalTypeInteger() {
    assertFalse( OrcSpec.DataType.INTEGER.isLogicalType() );
  }

  // ============ Tests for getBaseType() ============
  @Test
  public void testGetBaseTypeBoolean() {
    assertEquals( "LongColumnVector", OrcSpec.DataType.BOOLEAN.getBaseType() );
  }

  @Test
  public void testGetBaseTypeBinary() {
    assertEquals( "BytesColumnVector", OrcSpec.DataType.BINARY.getBaseType() );
  }

  @Test
  public void testGetBaseTypeString() {
    assertEquals( "BytesColumnVector", OrcSpec.DataType.STRING.getBaseType() );
  }

  @Test
  public void testGetBaseTypeFloat() {
    assertEquals( "DoubleColumnVector", OrcSpec.DataType.FLOAT.getBaseType() );
  }

  @Test
  public void testGetBaseTypeDecimal() {
    assertEquals( "DecimalColumnVector", OrcSpec.DataType.DECIMAL.getBaseType() );
  }

  @Test
  public void testGetBaseTypeTimestamp() {
    assertEquals( "TimestampColumnVector", OrcSpec.DataType.TIMESTAMP.getBaseType() );
  }

  @Test
  public void testGetBaseTypeNull() {
    assertEquals( "null", OrcSpec.DataType.NULL.getBaseType() );
  }

  // ============ Tests for getLogicalType() ============
  @Test
  public void testGetLogicalTypeChar() {
    assertNull( OrcSpec.DataType.CHAR.getLogicalType() );
  }

  @Test
  public void testGetLogicalTypeVarChar() {
    assertNull( OrcSpec.DataType.VARCHAR.getLogicalType() );
  }

  @Test
  public void testGetLogicalTypeNull() {
    assertNull( OrcSpec.DataType.NULL.getLogicalType() );
  }

  @Test
  public void testGetLogicalTypeInteger() {
    assertNull( OrcSpec.DataType.INTEGER.getLogicalType() );
  }

  // ============ Tests for getType() ============
  @Test
  public void testGetTypeBaseTypeForChar() {
    // CHAR has logicalType=null, so getType() returns baseType
    assertEquals( "BytesColumnVector", OrcSpec.DataType.CHAR.getType() );
  }

  @Test
  public void testGetTypeBaseType() {
    assertEquals( "LongColumnVector", OrcSpec.DataType.BOOLEAN.getType() );
  }

  @Test
  public void testGetTypeBaseTypeForVarChar() {
    // VARCHAR has logicalType=null, so getType() returns baseType
    assertEquals( "BytesColumnVector", OrcSpec.DataType.VARCHAR.getType() );
  }

  // ============ Tests for isDisplayable() ============
  @Test
  public void testIsDisplayableBoolean() {
    assertTrue( OrcSpec.DataType.BOOLEAN.isDisplayable() );
  }

  @Test
  public void testIsDisplayableString() {
    assertTrue( OrcSpec.DataType.STRING.isDisplayable() );
  }

  @Test
  public void testIsDisplayableInteger() {
    assertTrue( OrcSpec.DataType.INTEGER.isDisplayable() );
  }

  @Test
  public void testIsDisplayableTimestamp() {
    assertTrue( OrcSpec.DataType.TIMESTAMP.isDisplayable() );
  }

  @Test
  public void testIsNotDisplayableStruct() {
    assertFalse( OrcSpec.DataType.STRUCT.isDisplayable() );
  }

  @Test
  public void testIsNotDisplayableList() {
    assertFalse( OrcSpec.DataType.LIST.isDisplayable() );
  }

  @Test
  public void testIsNotDisplayableMap() {
    assertFalse( OrcSpec.DataType.MAP.isDisplayable() );
  }

  @Test
  public void testIsNotDisplayableUnion() {
    assertFalse( OrcSpec.DataType.UNION.isDisplayable() );
  }

  // ============ Tests for getName() ============
  @Test
  public void testGetNameNull() {
    assertEquals( "Null", OrcSpec.DataType.NULL.getName() );
  }

  @Test
  public void testGetNameBoolean() {
    assertEquals( "Boolean", OrcSpec.DataType.BOOLEAN.getName() );
  }

  @Test
  public void testGetNameString() {
    assertEquals( "String", OrcSpec.DataType.STRING.getName() );
  }

  @Test
  public void testGetNameTimestamp() {
    assertEquals( "Timestamp", OrcSpec.DataType.TIMESTAMP.getName() );
  }

  @Test
  public void testGetNameDecimal() {
    assertEquals( "Decimal", OrcSpec.DataType.DECIMAL.getName() );
  }

  // ============ Tests for getPentahoType() ============
  @Test
  public void testGetPentahoTypeNull() {
    assertEquals( ValueMetaInterface.TYPE_NONE, OrcSpec.DataType.NULL.getPentahoType() );
  }

  @Test
  public void testGetPentahoTypeBoolean() {
    assertEquals( ValueMetaInterface.TYPE_BOOLEAN, OrcSpec.DataType.BOOLEAN.getPentahoType() );
  }

  @Test
  public void testGetPentahoTypeString() {
    assertEquals( ValueMetaInterface.TYPE_STRING, OrcSpec.DataType.STRING.getPentahoType() );
  }

  @Test
  public void testGetPentahoTypeInteger() {
    assertEquals( ValueMetaInterface.TYPE_INTEGER, OrcSpec.DataType.INTEGER.getPentahoType() );
  }

  @Test
  public void testGetPentahoTypeDate() {
    assertEquals( ValueMetaInterface.TYPE_DATE, OrcSpec.DataType.DATE.getPentahoType() );
  }

  @Test
  public void testGetPentahoTypeTimestamp() {
    assertEquals( ValueMetaInterface.TYPE_TIMESTAMP, OrcSpec.DataType.TIMESTAMP.getPentahoType() );
  }

  @Test
  public void testGetPentahoTypeBinary() {
    assertEquals( ValueMetaInterface.TYPE_BINARY, OrcSpec.DataType.BINARY.getPentahoType() );
  }

  @Test
  public void testGetPentahoTypeNumber() {
    assertEquals( ValueMetaInterface.TYPE_NUMBER, OrcSpec.DataType.FLOAT.getPentahoType() );
  }

  @Test
  public void testGetPentahoTypeBigNumber() {
    assertEquals( ValueMetaInterface.TYPE_BIGNUMBER, OrcSpec.DataType.DECIMAL.getPentahoType() );
  }

  // ============ Tests for getPdiType() ============
  @Test
  public void testGetPdiTypeBoolean() {
    assertEquals( ValueMetaInterface.TYPE_BOOLEAN, OrcSpec.DataType.BOOLEAN.getPdiType() );
  }

  @Test
  public void testGetPdiTypeString() {
    assertEquals( ValueMetaInterface.TYPE_STRING, OrcSpec.DataType.STRING.getPdiType() );
  }

  @Test
  public void testGetPdiTypeInteger() {
    assertEquals( ValueMetaInterface.TYPE_INTEGER, OrcSpec.DataType.INTEGER.getPdiType() );
  }

  // ============ Tests for getSparkSqlType() ============
  @Test
  public void testGetSparkSqlTypeNull() {
    // SPARK SQL NULL_TYPE.ordinal() = 9
    assertEquals( SparkDataType.NULL_TYPE.ordinal(), OrcSpec.DataType.NULL.getSparkSqlType() );
  }

  @Test
  public void testGetSparkSqlTypeBoolean() {
    // Boolean should use BOOLEAN_TYPE
    assertEquals( SparkDataType.BOOLEAN_TYPE.ordinal(), OrcSpec.DataType.BOOLEAN.getSparkSqlType() );
  }

  @Test
  public void testGetSparkSqlTypeTinyIntIsByteType() {
    // TinyInt uses BYTE_TYPE since Spark reads tinyint as byte type
    // Although the converter is null (value stays as Long in Spark), the SQL type is BYTE_TYPE
    assertEquals( SparkDataType.BYTE_TYPE.ordinal(), OrcSpec.DataType.TINYINT.getSparkSqlType() );
  }

  // ============ Tests for getSparkOutputConverter() ============
  @Test
  public void testGetSparkOutputConverterNull() {
    assertNull( OrcSpec.DataType.NULL.getSparkOutputConverter() );
  }

  @Test
  public void testGetSparkOutputConverterString() {
    assertNull( OrcSpec.DataType.STRING.getSparkOutputConverter() );
  }

  @Test
  public void testGetSparkOutputConverterSmallInt() {
    // SmallInt should have a converter to convert Long to Short
    assertNotNull( OrcSpec.DataType.SMALLINT.getSparkOutputConverter() );
    Long input = 1000L;
    Short result = (Short) OrcSpec.DataType.SMALLINT.getSparkOutputConverter().apply( input );
    assertEquals( Short.valueOf( (short) 1000 ), result );
  }

  @Test
  public void testGetSparkOutputConverterInteger() {
    // Integer should have a converter to convert Long to Integer
    assertNotNull( OrcSpec.DataType.INTEGER.getSparkOutputConverter() );
    Long input = 100000L;
    Integer result = (Integer) OrcSpec.DataType.INTEGER.getSparkOutputConverter().apply( input );
    assertEquals( Integer.valueOf( 100000 ), result );
  }

  @Test
  public void testGetSparkOutputConverterFloat() {
    // Float should have a converter to convert Double to Float
    assertNotNull( OrcSpec.DataType.FLOAT.getSparkOutputConverter() );
    Double input = 3.14159;
    Float result = (Float) OrcSpec.DataType.FLOAT.getSparkOutputConverter().apply( input );
    Assert.assertTrue( Math.abs( result - 3.14159f ) < 0.001 );
  }

  @Test
  public void testGetSparkOutputConverterDate() {
    // Date should have a converter to convert Date to java.sql.Date
    assertNotNull( OrcSpec.DataType.DATE.getSparkOutputConverter() );
    LocalDate localDate = LocalDate.of( 2025, 1, 15 );
    LocalDateTime dateTime = localDate.atTime( 14, 30, 20 );
    Date date = Date.from( dateTime.atZone( ZoneId.systemDefault() ).toInstant() );
    Date resultDate = (Date) OrcSpec.DataType.DATE.getSparkOutputConverter().apply( date );
    Assert.assertTrue( resultDate instanceof java.sql.Date );
    assertEquals( date, resultDate );
  }

  // ============ Tests for getDisplayableTypeNames() ============
  @Test
  public void testGetDisplayableTypeNames() {
    String[] displayableNames = OrcSpec.DataType.getDisplayableTypeNames();
    Assert.assertNotNull( displayableNames );
    Assert.assertTrue( displayableNames.length > 0 );
    // Should contain displayable type names in sorted order
    for ( String name : displayableNames ) {
      Assert.assertNotNull( name );
      Assert.assertFalse( name.isEmpty() );
    }
  }

  @Test
  public void testGetDisplayableTypeNamesSorted() {
    String[] displayableNames = OrcSpec.DataType.getDisplayableTypeNames();
    // Verify it's sorted
    for ( int i = 0; i < displayableNames.length - 1; i++ ) {
      Assert.assertTrue( displayableNames[i].compareTo( displayableNames[i + 1] ) <= 0 );
    }
  }

  @Test
  public void testGetDisplayableTypeNamesContainsExpected() {
    String[] displayableNames = OrcSpec.DataType.getDisplayableTypeNames();
    boolean hasBoolean = false;
    boolean hasString = false;
    boolean hasInteger = false;
    for ( String name : displayableNames ) {
      if ( "Boolean".equals( name ) ) {
        hasBoolean = true;
      }
      if ( "String".equals( name ) ) {
        hasString = true;
      }
      if ( "Int".equals( name ) ) {
        hasInteger = true;
      }
    }
    Assert.assertTrue( hasBoolean );
    Assert.assertTrue( hasString );
    Assert.assertTrue( hasInteger );
  }

  @Test
  public void testGetDisplayableTypeNamesDoesNotContainNonDisplayable() {
    String[] displayableNames = OrcSpec.DataType.getDisplayableTypeNames();
    for ( String name : displayableNames ) {
      assertNotEquals( "Struct", name );
      assertNotEquals( "List", name );
      assertNotEquals( "Union", name );
    }
  }

  // ============ Tests for Data Type Constants ============
  @Test
  public void testConstantDefaultDecimalPrecision() {
    assertEquals( 20, OrcSpec.DEFAULT_DECIMAL_PRECISION );
  }

  @Test
  public void testConstantDefaultDecimalScale() {
    assertEquals( 10, OrcSpec.DEFAULT_DECIMAL_SCALE );
  }

  // ============ Tests for All Data Types ============
  @Test
  public void testAllDataTypesHaveUniqueIds() {
    OrcSpec.DataType[] allTypes = OrcSpec.DataType.values();
    for ( int i = 0; i < allTypes.length; i++ ) {
      for ( int j = i + 1; j < allTypes.length; j++ ) {
        assertNotEquals( "Data types must have unique IDs", 
          allTypes[i].getId(), allTypes[j].getId() );
      }
    }
  }

  @Test
  public void testAllDataTypesHaveNames() {
    OrcSpec.DataType[] allTypes = OrcSpec.DataType.values();
    for ( OrcSpec.DataType type : allTypes ) {
      assertNotNull( "All data types must have a name", type.getName() );
      assertFalse( "Data type name cannot be empty", type.getName().isEmpty() );
    }
  }

  @Test
  public void testNumericTypesHaveCorrectBaseTypes() {
    assertEquals( "LongColumnVector", OrcSpec.DataType.TINYINT.getBaseType() );
    assertEquals( "LongColumnVector", OrcSpec.DataType.SMALLINT.getBaseType() );
    assertEquals( "LongColumnVector", OrcSpec.DataType.INTEGER.getBaseType() );
    assertEquals( "LongColumnVector", OrcSpec.DataType.BIGINT.getBaseType() );
    assertEquals( "DoubleColumnVector", OrcSpec.DataType.FLOAT.getBaseType() );
    assertEquals( "DoubleColumnVector", OrcSpec.DataType.DOUBLE.getBaseType() );
    assertEquals( "DecimalColumnVector", OrcSpec.DataType.DECIMAL.getBaseType() );
  }

  @Test
  public void testStringTypesHaveCorrectBaseTypes() {
    assertEquals( "BytesColumnVector", OrcSpec.DataType.BINARY.getBaseType() );
    assertEquals( "BytesColumnVector", OrcSpec.DataType.STRING.getBaseType() );
    assertEquals( "BytesColumnVector", OrcSpec.DataType.CHAR.getBaseType() );
    assertEquals( "BytesColumnVector", OrcSpec.DataType.VARCHAR.getBaseType() );
  }
}



