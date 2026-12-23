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

import com.pentaho.di.engine.spark.api.IFormatDataType;
import com.pentaho.di.engine.spark.api.IObjectConverter;
import com.pentaho.di.engine.spark.api.SparkDataType;
import org.pentaho.di.core.row.ValueMetaInterface;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;

public class ParquetSpec {
  public static final int DEFAULT_DECIMAL_PRECISION = 20;
  public static final int DEFAULT_DECIMAL_SCALE = 0;

  public enum DataType implements IFormatDataType {
    NULL( 0, true, "null", null, false, "Null", ValueMetaInterface.TYPE_NONE, SparkDataType.NULL_TYPE.ordinal(), null ),
    BINARY( 1, true, "binary", null, true, "ByteArray", ValueMetaInterface.TYPE_BINARY,
      SparkDataType.BINARY_TYPE.ordinal(), null ),
    BOOLEAN( 2, true, "boolean", null, true, "Boolean", ValueMetaInterface.TYPE_BOOLEAN,
      SparkDataType.BOOLEAN_TYPE.ordinal(), null ),
    DOUBLE( 3, true, "double", null, true, "Double", ValueMetaInterface.TYPE_NUMBER,
      SparkDataType.DOUBLE_TYPE.ordinal(), null ),
    FLOAT( 4, true, "float", null, true, "Float", ValueMetaInterface.TYPE_NUMBER, SparkDataType.FLOAT_TYPE.ordinal(),
      ( input ) -> {
        return ( (Double) input ).floatValue();
      } ),
    INT_32( 5, true, "int32", null, true, "Int32", ValueMetaInterface.TYPE_INTEGER,
      SparkDataType.INTEGER_TYPE.ordinal(), ( input ) -> {
      return ( (Long) input ).intValue();
    } ),
    FIXED_LEN_BYTE_ARRAY( 6, true, "fixed_len_byte_array", null, true, "FixedLengthByteArray",
      ValueMetaInterface.TYPE_BINARY, SparkDataType.BINARY_TYPE.ordinal(), null ),
    DECIMAL( 7, false, "binary", null, true, "Decimal", ValueMetaInterface.TYPE_BIGNUMBER,
      SparkDataType.DECIMAL_TYPE.ordinal(), null ),
    DECIMAL_INT_32( 8, false, "int32", null, true, "Decimal", ValueMetaInterface.TYPE_BIGNUMBER,
      SparkDataType.DECIMAL_TYPE.ordinal(), null ),
    DECIMAL_INT_64( 9, false, "int64", null, true, "Decimal", ValueMetaInterface.TYPE_BIGNUMBER,
      SparkDataType.DECIMAL_TYPE.ordinal(), null ),
    DECIMAL_FIXED_LEN_BYTE_ARRAY( 10, false, "fixed_len_byte_array", null, true, "Decimal",
      ValueMetaInterface.TYPE_BIGNUMBER, SparkDataType.DECIMAL_TYPE.ordinal(), null ),
    DATE( 11, false, "int32", null, true, "Date", ValueMetaInterface.TYPE_DATE, SparkDataType.DATE_TYPE.ordinal(),
      ( input ) -> {
        return new java.sql.Date( ( (Date) input ).getTime() );
      } ),
    ENUM( 12, false, "binary", null, true, "Enum", ValueMetaInterface.TYPE_STRING, SparkDataType.BINARY_TYPE.ordinal(),
      null ),
    INT_8( 13, false, "int32", null, true, "Int8", ValueMetaInterface.TYPE_INTEGER, SparkDataType.SHORT_TYPE.ordinal(),
      ( input ) -> {
        return ( (Long) input ).shortValue();
      } ),
    INT_16( 14, false, "int32", null, true, "Int16", ValueMetaInterface.TYPE_INTEGER,
      SparkDataType.SHORT_TYPE.ordinal(), ( input ) -> {
      return ( (Long) input ).shortValue();
    } ),
    INT_64( 15, false, "int64", null, true, "Int64", ValueMetaInterface.TYPE_INTEGER, SparkDataType.LONG_TYPE.ordinal(),
      null ),
    INT_96( 16, false, "int96", null, true, "Int96", ValueMetaInterface.TYPE_TIMESTAMP,
      SparkDataType.TIMESTAMP_TYPE.ordinal(), null ),
    UINT_8( 17, false, "int32", null, true, "UInt8", ValueMetaInterface.TYPE_INTEGER,
      SparkDataType.SHORT_TYPE.ordinal(), ( input ) -> {
      return ( (Long) input ).shortValue();
    } ),
    UINT_16( 18, false, "int32", null, true, "UInt16", ValueMetaInterface.TYPE_INTEGER,
      SparkDataType.SHORT_TYPE.ordinal(), ( input ) -> {
      return ( (Long) input ).shortValue();
    } ),
    UINT_32( 19, false, "int32", null, true, "UInt32", ValueMetaInterface.TYPE_INTEGER,
      SparkDataType.INTEGER_TYPE.ordinal(), ( input ) -> {
      return ( (Long) input ).intValue();
    } ),
    UINT_64( 20, false, "int64", null, true, "UInt64", ValueMetaInterface.TYPE_INTEGER,
      SparkDataType.LONG_TYPE.ordinal(), null ),
    UTF8( 21, false, "binary", null, true, "UTF8", ValueMetaInterface.TYPE_STRING, SparkDataType.STRING_TYPE.ordinal(),
      null ),
    TIME_MILLIS( 22, false, "int32", null, true, "TimeMillis", ValueMetaInterface.TYPE_TIMESTAMP,
      SparkDataType.NULL_TYPE.ordinal(), null ),
    TIMESTAMP_MILLIS( 23, false, "int64", null, true, "TimestampMillis", ValueMetaInterface.TYPE_TIMESTAMP,
      SparkDataType.TIMESTAMP_TYPE.ordinal(), null ),
    BSON( 24, false, "binary", null, false, "BSON", ValueMetaInterface.TYPE_NONE, SparkDataType.NULL_TYPE.ordinal(),
      null ),
    INTERVAL( 25, false, "fixed_len_byte_array", null, false, "Interval", ValueMetaInterface.TYPE_NONE,
      SparkDataType.NULL_TYPE.ordinal(), null ),
    JSON( 26, false, "binary", null, false, "JSON", ValueMetaInterface.TYPE_NONE, SparkDataType.NULL_TYPE.ordinal(),
      null ),
    LIST( 27, false, "", null, false, "List", ValueMetaInterface.TYPE_NONE, SparkDataType.NULL_TYPE.ordinal(), null ),
    MAP( 28, false, "", null, false, "Map", ValueMetaInterface.TYPE_NONE, SparkDataType.NULL_TYPE.ordinal(), null ),
    MAP_KEY_VALUE( 29, false, "", null, false, "MapKeyValue", ValueMetaInterface.TYPE_NONE,
      SparkDataType.NULL_TYPE.ordinal(), null ),
    STRUCT( 30, false, "", null, false, "Struct", ValueMetaInterface.TYPE_NONE, SparkDataType.NULL_TYPE.ordinal(),
      null ),
    UNION( 31, false, "", null, false, "Union", ValueMetaInterface.TYPE_NONE, SparkDataType.NULL_TYPE.ordinal(), null );

    private static final ArrayList<ParquetSpec.DataType> enumValues = new ArrayList<ParquetSpec.DataType>() {
      {
        for ( ParquetSpec.DataType dataType : ParquetSpec.DataType.values() ) {
          add( dataType.getId(), dataType );
        }
      }
    };
    private final int id;
    private final boolean isPrimitive;
    private final String baseType;
    private final String logicalType;
    private final boolean displayable;
    private final String name;
    private final int pdiType;
    private final int sparkSqlType;
    private final IObjectConverter sparkOutputConverter;

    DataType( int id, boolean isPrimitiveType, String baseType, String logicalType, boolean displayable, String name,
              int pdiType, int sparkSqlType, IObjectConverter sparkOutputConverter ) {
      this.id = id;
      this.isPrimitive = isPrimitiveType;
      this.baseType = baseType;
      this.logicalType = logicalType;
      this.displayable = displayable;
      this.name = name;
      this.pdiType = pdiType;
      this.sparkSqlType = sparkSqlType;
      this.sparkOutputConverter = sparkOutputConverter;
    }

    public static ParquetSpec.DataType getDataType( int id ) {
      return enumValues.get( id );
    }

    public static String[] getDisplayableTypeNames() {
      return Arrays.stream( ParquetSpec.DataType.values() )
        .filter( ParquetSpec.DataType::isDisplayable )
        .map( ParquetSpec.DataType::getName )
        .sorted()
        .toArray( String[]::new );
    }

    @Override
    public int getId() {
      return this.id;
    }

    public boolean isPrimitiveType() {
      return isPrimitive;
    }

    public boolean isComplexType() {
      return !isPrimitive && ( logicalType == null );
    }

    public boolean isLogicalType() {
      return logicalType != null;
    }

    @Override
    public String getBaseType() {
      return baseType;
    }

    @Override
    public String getLogicalType() {
      return logicalType;
    }

    public String getType() {
      return isLogicalType() ? logicalType : baseType;
    }

    public boolean isDisplayable() {
      return this.displayable;
    }

    @Override
    public String getName() {
      return name;
    }

    @Override
    public int getPdiType() {
      return pdiType;
    }

    @Override
    public int getSparkSqlType() {
      return sparkSqlType;
    }

    @Override
    public IObjectConverter getSparkOutputConverter() {
      return sparkOutputConverter;
    }
  }
}
