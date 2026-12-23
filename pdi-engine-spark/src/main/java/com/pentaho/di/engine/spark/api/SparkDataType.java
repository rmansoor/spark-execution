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

package com.pentaho.di.engine.spark.api;


import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;

import java.util.ArrayList;

public enum SparkDataType {
  BINARY_TYPE( DataTypes.BinaryType ),
  BOOLEAN_TYPE( DataTypes.BooleanType ),
  BYTE_TYPE( DataTypes.ByteType ),
  DATE_TYPE( DataTypes.DateType ),
  DECIMAL_TYPE( DataTypes.createDecimalType( 18, 4 ) ),
  DOUBLE_TYPE( DataTypes.DoubleType ),
  FLOAT_TYPE( DataTypes.FloatType ),
  INTEGER_TYPE( DataTypes.IntegerType ),
  LONG_TYPE( DataTypes.LongType ),
  NULL_TYPE( DataTypes.NullType ),
  SHORT_TYPE( DataTypes.ShortType ),
  STRING_TYPE( DataTypes.StringType ),
  TIMESTAMP_TYPE( DataTypes.TimestampType );

  public static final SparkDataType values[] = values();
  private static final ArrayList<SparkDataType> enumValues = new ArrayList<SparkDataType>() {
    {
      for ( SparkDataType dataType : SparkDataType.values() ) {
        add( dataType.ordinal(), dataType );
      }
    }
  };
  private final DataType dataType;

  SparkDataType( DataType dataType ) {
    this.dataType = dataType;
  }

  public static DataType getDataType( int typeValue ) {
    return enumValues.get( typeValue ).getDataType();
  }

  public DataType getDataType() {
    return dataType;
  }

}
