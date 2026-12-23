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
import java.util.Date;

public class AvroSpec {
  public static final String TYPE_RECORD = "record";
  public static final String DOC = "doc";
  public static final String FIELDS_NODE = "fields";
  public static final String NAMESPACE_NODE = "namespace";
  public static final String NAME_NODE = "name";
  public static final String TYPE_NODE = "type";
  public static final String DEFAULT_NODE = "default";
  public static final String LOGICAL_TYPE = "logicalType";
  public static final String FIXED = "fixed";

  public enum DataType implements IFormatDataType {
    NULL( 0, true, "null", null, "Null", ValueMetaInterface.TYPE_NONE, SparkDataType.INTEGER_TYPE.ordinal(), null ),
    BOOLEAN( 1, true, "boolean", null, "Boolean", ValueMetaInterface.TYPE_BOOLEAN,
      SparkDataType.BOOLEAN_TYPE.ordinal(), null ),
    INTEGER( 2, true, "int", null, "Integer", ValueMetaInterface.TYPE_INTEGER, SparkDataType.INTEGER_TYPE.ordinal(),
      ( input ) -> (int) ( (Long) input ).longValue() ),
    LONG( 3, true, "long", null, "Long", ValueMetaInterface.TYPE_INTEGER, SparkDataType.LONG_TYPE.ordinal(), null ),
    FLOAT( 4, true, "float", null, "Float", ValueMetaInterface.TYPE_NUMBER, SparkDataType.FLOAT_TYPE.ordinal(),
      ( input ) -> (float) ( (Double) input ).doubleValue() ),
    DOUBLE( 5, true, "double", null, "Double", ValueMetaInterface.TYPE_NUMBER, SparkDataType.DOUBLE_TYPE.ordinal(),
      null ),
    BYTES( 6, true, "bytes", null, "Bytes", ValueMetaInterface.TYPE_BINARY, SparkDataType.BINARY_TYPE.ordinal(), null ),
    STRING( 7, true, "string", null, "String", ValueMetaInterface.TYPE_STRING, SparkDataType.STRING_TYPE.ordinal(),
      null ),
    RECORD( 8, true, "record", null, "Record", ValueMetaInterface.TYPE_NONE, SparkDataType.NULL_TYPE.ordinal(), null ),
    ENUM( 9, true, "enum", null, "Enum", ValueMetaInterface.TYPE_NONE, SparkDataType.NULL_TYPE.ordinal(), null ),
    ARRAY( 10, true, "array", null, "Array", ValueMetaInterface.TYPE_NONE, SparkDataType.NULL_TYPE.ordinal(), null ),
    MAP( 11, true, "map", null, "Map", ValueMetaInterface.TYPE_NONE, SparkDataType.NULL_TYPE.ordinal(), null ),
    FIXED( 12, true, AvroSpec.FIXED, null, "Fixed", ValueMetaInterface.TYPE_NONE, SparkDataType.NULL_TYPE.ordinal(), null ),
    DECIMAL( 13, true, "bytes", "decimal", "Decimal", ValueMetaInterface.TYPE_BIGNUMBER,
      SparkDataType.NULL_TYPE.ordinal(), null ),
    DATE( 14, true, "int", "date", "Date", ValueMetaInterface.TYPE_DATE, SparkDataType.DATE_TYPE.ordinal(),
      input -> {
        return
          null != input ? new java.sql.Date( ( (Date) input ).getTime() ) : null;
      } ),
    TIME_MILLIS( 15, true, "int", "time_millis", "Time", ValueMetaInterface.TYPE_TIMESTAMP,
      SparkDataType.NULL_TYPE.ordinal(), null ),
    TIME_MICROS( 16, true, "long", "time_micros", "Time In Microseconds", ValueMetaInterface.TYPE_TIMESTAMP,
      SparkDataType.NULL_TYPE.ordinal(), null ),
    TIMESTAMP_MILLIS( 17, true, "long", "timestamp_millis", "Timestamp In Milliseconds", ValueMetaInterface.TYPE_TIMESTAMP,
      SparkDataType.TIMESTAMP_TYPE.ordinal(), null ),
    TIMESTAMP_MICROS( 18, true, "long", "timestamp_micros", "Timestamp In Microseconds",
      ValueMetaInterface.TYPE_TIMESTAMP, SparkDataType.NULL_TYPE.ordinal(), null ),
    TIMESTAMP_NANOS( 19, true, "long", "timestamp_nanos", "Timestamp In Nanoseconds", ValueMetaInterface.TYPE_TIMESTAMP,
      SparkDataType.TIMESTAMP_TYPE.ordinal(), null ),
    DURATION( 20, true, AvroSpec.FIXED, "duration", "Duration", ValueMetaInterface.TYPE_NONE,
      SparkDataType.NULL_TYPE.ordinal(), null ),
    DECIMAL_FIXED( 21, true, AvroSpec.FIXED, "decimal", "Decimal Fixed", ValueMetaInterface.TYPE_BIGNUMBER,
      SparkDataType.NULL_TYPE.ordinal(), null );
    private static final ArrayList<DataType> enumValues = new ArrayList<>();

    static {
      for ( DataType dataType : DataType.values() ) {
        enumValues.add( dataType.getId(), dataType );
      }
    }

    private final int id;
    private final boolean isPrimitiveType;
    private final String baseType;
    private final String logicalType;
    private final String name;
    private final int pdiType;
    private final int sparkSqlType;
    private final IObjectConverter sparkOutputConverter;

    DataType( int id, boolean isPrimitiveType, String baseType, String logicalType, String name, int pdiType,
              int sparkSqlType, IObjectConverter sparkOutputConverter ) {
      this.id = id;
      this.isPrimitiveType = isPrimitiveType;
      this.baseType = baseType;
      this.logicalType = logicalType;
      this.name = name;
      this.pdiType = pdiType;
      this.sparkSqlType = sparkSqlType;
      this.sparkOutputConverter = sparkOutputConverter;
    }

    public static DataType getDataType( int id ) {
      return enumValues.get( id );
    }

    public int getId() {
      return id;
    }

    public boolean isPrimitiveType() {
      return isPrimitiveType;
    }

    @Override
    public String getBaseType() {
      return baseType;
    }

    @Override
    public String getLogicalType() {
      return logicalType;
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
