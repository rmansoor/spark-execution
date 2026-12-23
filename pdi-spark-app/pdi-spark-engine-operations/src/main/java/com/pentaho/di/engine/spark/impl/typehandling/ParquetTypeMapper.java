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

import com.pentaho.di.engine.spark.api.Field;
import com.pentaho.di.engine.spark.api.FormatField;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.hadoop.shim.api.format.IParquetInputField;
import org.pentaho.hadoop.shim.api.format.IParquetOutputField;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.Date;
import java.util.List;
import java.util.stream.Collectors;

import static org.apache.spark.sql.types.DataTypes.IntegerType;
import static org.apache.spark.sql.types.DataTypes.ShortType;
import static org.apache.spark.sql.types.DataTypes.StringType;

public class ParquetTypeMapper extends FormatStructTypeMapper {

  //Used For input
  public ParquetTypeMapper( IParquetInputField[] parquetInputFields, StructType schema ) {
    iFormatDataTypeProvider = new FormatDataTypeProvider( ParquetSpec.DataType.class );
    generateInputFormatFields( parquetInputFields, schema );
  }

  //Used for Output
  public ParquetTypeMapper( RowMetaInterface parquetInputFields,
                            List<? extends IParquetOutputField> parquetOutputFields, boolean allowNullables ) {

    iFormatDataTypeProvider = new FormatDataTypeProvider( ParquetSpec.DataType.class );

    //parquetInputfields are the fields in the field list for the parquet output step
    List<Field> incomingPdiFields = SparkTypeMapper.from( parquetInputFields );
    generateOutputFormatFields( parquetOutputFields, incomingPdiFields, allowNullables );
  }

  //On Parquet input, convert the parquet input fields to a Field List
  public static List<Field> from( List<? extends IParquetInputField> parquetInputFields ) {
    return parquetInputFields.stream()
      .map( field -> Field.FieldBuilder.builder()
        .path( field.getFormatFieldName() )
        .name( field.getPentahoFieldName() )
        .type( field.getFormatType() )
        .build() )
      .collect( Collectors.toList() );
  }


  /**
   * @see <a href ="insert URL here"> Parquet/Spark type
   * mapping</a>
   */
  @Override
  protected Object sparkToStaging( Object value, DataType sparkSqlType, FormatField formatField ) {
    // see link in class javadoc for info on conversions used here.
    Object retVal;
    if ( value == null ) {
      return null;
    }
    if ( isDate( formatField.getPdiField().getType() ) ) {
      if ( sparkSqlType == IntegerType ) {
        // Parquet stores dates as integers (number of days since 1/1/1970)
        LocalDate localDate = LocalDate.ofEpochDay( 0 ).plusDays( (Integer) value );
        return Date.from( localDate.atStartOfDay( ZoneId.systemDefault() ).toInstant() ).getTime();
      } else {
        // Parquet internally stores timestamp as a long
        retVal = value;
      }
    } else if ( sparkSqlType == ShortType ) {
      retVal = Long.valueOf( (Short) value );
    } else if ( sparkSqlType == StringType
      && formatField.getStagingField().getType() == ValueMetaInterface.TYPE_BIGNUMBER ) {
      // DecimalType is stored as a string.
      retVal = new BigDecimal( value.toString() );
    } else {
      retVal = super.sparkToStaging( value, sparkSqlType, formatField );
    }
    return retVal;
  }
}
