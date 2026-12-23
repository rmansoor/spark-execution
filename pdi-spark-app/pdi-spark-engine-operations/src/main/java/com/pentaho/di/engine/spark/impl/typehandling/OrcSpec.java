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

public class OrcSpec {
  public static final int DEFAULT_DECIMAL_PRECISION = 20;
  public static final int DEFAULT_DECIMAL_SCALE = 10;

  public enum DataType implements IFormatDataType {
    NULL( 0, true, "null", null, false, "Null", ValueMetaInterface.TYPE_NONE, SparkDataType.NULL_TYPE.ordinal(), null ),
    BOOLEAN( 1, true, "LongColumnVector", null, true, "Boolean", ValueMetaInterface.TYPE_BOOLEAN,
      SparkDataType.BOOLEAN_TYPE.ordinal(), null ),
    TINYINT( 2, true, "LongColumnVector", null, true, "TinyInt", ValueMetaInterface.TYPE_INTEGER,
      SparkDataType.BYTE_TYPE.ordinal(), null ),
    SMALLINT( 3, true, "LongColumnVector", null, true, "SmallInt", ValueMetaInterface.TYPE_INTEGER,
      SparkDataType.SHORT_TYPE.ordinal(), ( input ) -> {
      return ( (Long) input ).shortValue();
    } ),
    INTEGER( 4, true, "LongColumnVector", null, true, "Int", ValueMetaInterface.TYPE_INTEGER,
      SparkDataType.INTEGER_TYPE.ordinal(), ( input ) -> {
      return ( (Long) input ).intValue();
    } ),
    BIGINT( 5, true, "LongColumnVector", null, true, "BigInt", ValueMetaInterface.TYPE_INTEGER,
      SparkDataType.LONG_TYPE.ordinal(), null ),
    BINARY( 6, true, "BytesColumnVector", null, true, "Binary", ValueMetaInterface.TYPE_BINARY,
      SparkDataType.BINARY_TYPE.ordinal(), null ),
    FLOAT( 7, true, "DoubleColumnVector", null, true, "Float", ValueMetaInterface.TYPE_NUMBER,
      SparkDataType.FLOAT_TYPE.ordinal(), ( input ) -> {
      return ( (Double) input ).floatValue();
    } ),
    DOUBLE( 8, true, "DoubleColumnVector", null, true, "Double", ValueMetaInterface.TYPE_NUMBER,
      SparkDataType.DOUBLE_TYPE.ordinal(), null ),
    DECIMAL( 9, true, "DecimalColumnVector", null, true, "Decimal", ValueMetaInterface.TYPE_BIGNUMBER,
      SparkDataType.DECIMAL_TYPE.ordinal(), null ),
    STRING( 10, true, "BytesColumnVector", null, true, "String", ValueMetaInterface.TYPE_STRING,
      SparkDataType.STRING_TYPE.ordinal(), null ),
    CHAR( 11, true, "BytesColumnVector", null, true, "Char", ValueMetaInterface.TYPE_STRING,
      SparkDataType.NULL_TYPE.ordinal(), null ),
    VARCHAR( 12, true, "BytesColumnVector", null, true, "VarChar", ValueMetaInterface.TYPE_STRING,
      SparkDataType.NULL_TYPE.ordinal(), null ),
    TIMESTAMP( 13, true, "TimestampColumnVector", null, true, "Timestamp", ValueMetaInterface.TYPE_TIMESTAMP,
      SparkDataType.TIMESTAMP_TYPE.ordinal(), null ),
    DATE( 14, true, "LongColumnVector", null, true, "Date", ValueMetaInterface.TYPE_DATE,
      SparkDataType.DATE_TYPE.ordinal(), ( input ) -> {
      return new java.sql.Date( ( (Date) input ).getTime() );
    } ),
    STRUCT( 15, true, "StructColumnVector", null, false, "Struct", ValueMetaInterface.TYPE_NONE,
      SparkDataType.NULL_TYPE.ordinal(), null ),
    LIST( 16, true, "ListColumnVector", null, false, "List", ValueMetaInterface.TYPE_NONE,
      SparkDataType.NULL_TYPE.ordinal(), null ),
    MAP( 17, true, "MapColumnVector", null, false, "List", ValueMetaInterface.TYPE_NONE,
      SparkDataType.NULL_TYPE.ordinal(), null ),
    UNION( 18, true, "UnionColumnVector", null, false, "Union", ValueMetaInterface.TYPE_NONE,
      SparkDataType.NULL_TYPE.ordinal(), null );

    private static final ArrayList<DataType> enumValues = new ArrayList<DataType>() {
      {
        for ( DataType dataType : DataType.values() ) {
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
    private final int pentahoType;
    private final int sparkSqlType;
    private final IObjectConverter sparkOutputConverter;

    DataType( int id, boolean isPrimitiveType, String baseType, String logicalType, boolean displayable, String name,
              int pentahoType, int sparkSqlType, IObjectConverter sparkOutputConverter ) {
      this.id = id;
      this.isPrimitive = isPrimitiveType;
      this.baseType = baseType;
      this.logicalType = logicalType;
      this.displayable = displayable;
      this.name = name;
      this.pentahoType = pentahoType;
      this.sparkSqlType = sparkSqlType;
      this.sparkOutputConverter = sparkOutputConverter;
    }

    public static DataType getDataType( int id ) {
      return enumValues.get( id );
    }

    public static String[] getDisplayableTypeNames() {
      return Arrays.stream( OrcSpec.DataType.values() )
        .filter( DataType::isDisplayable )
        .map( DataType::getName )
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

    public int getPentahoType() {
      return pentahoType;
    }

    @Override
    public int getPdiType() {
      return pentahoType;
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
