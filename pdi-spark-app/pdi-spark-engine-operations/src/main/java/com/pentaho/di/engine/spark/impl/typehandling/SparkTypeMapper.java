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

import com.google.common.base.Preconditions;
import com.pentaho.di.engine.spark.api.Field;
import com.pentaho.di.engine.spark.api.FormatField;
import com.pentaho.di.engine.spark.api.SparkDataType;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.api.TypeMapper;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.core.exception.KettleValueException;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaBase;
import org.pentaho.di.core.row.value.ValueMetaConversionException;
import org.pentaho.di.core.row.value.ValueMetaConverter;
import org.pentaho.di.core.row.value.ValueMetaFactory;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.di.i18n.BaseMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.sql.Timestamp;
import java.text.ParseException;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.spark.sql.types.DataTypes.BinaryType;
import static org.apache.spark.sql.types.DataTypes.FloatType;
import static org.apache.spark.sql.types.DataTypes.IntegerType;
import static org.apache.spark.sql.types.DataTypes.StringType;
import static org.apache.spark.sql.types.DataTypes.TimestampType;
import static org.pentaho.di.core.row.ValueMetaInterface.TYPE_DATE;
import static org.pentaho.di.core.row.ValueMetaInterface.TYPE_INET;
import static org.pentaho.di.core.row.ValueMetaInterface.TYPE_TIMESTAMP;

public class SparkTypeMapper implements TypeMapper<StructType> {
  private static final Logger LOG = LoggerFactory.getLogger( SparkTypeMapper.class );

  protected List<FormatField> formatFields;
  static final DataType DEFAULT_DECIMAL_TYPE = DataTypes.createDecimalType( 18, 4 );

  ValueMetaConverter valueMetaConverter = new ValueMetaConverter();

  private static DataType getSparkType( FormatField formatField ) {
    Preconditions.checkElementIndex( formatField.getSparkField().getType(), SparkDataType.values.length,
      msg( "ERROR.Spark_Datatype_Not_Found", formatField.getSparkField().getName(),
        formatField.getSparkField().getType() ) );
    DataType sparkDataType = SparkDataType.values[ formatField.getSparkField().getType() ].getDataType();
    if ( sparkDataType.sameType( DEFAULT_DECIMAL_TYPE ) ) {
      int length = formatField.getSparkField().getLength();
      int precision = formatField.getSparkField().getPrecision();
      //otherwise just use the default type
      if ( length > 0 ) {
        precision = ( precision > length ) ? length : precision;
        return DataTypes.createDecimalType( length, ( precision < 0 ) ? 0 : precision );
      }
    }
    return sparkDataType;
  }

  //Convert the rowMeta to list of Field objects with column Ordinal
  public static List<Field> from( RowMetaInterface rowMeta ) {
    final ArrayList<Field> fields = new ArrayList<>();
    for ( int i = 0; i < rowMeta.size(); i++ ) {
      final ValueMetaInterface valueMeta = rowMeta.getValueMeta( i );
      final int type = valueMeta.getType();
      Field.FieldBuilder builder = Field.builder()
        .name( rowMeta.getFieldNames()[ i ] )
        .type( type )
        .precision( valueMeta.getPrecision() )
        .length( valueMeta.getLength() )
        .columnOrdinal( i );
      if ( type == TYPE_DATE || type == TYPE_TIMESTAMP ) {
        Preconditions.checkArgument( valueMeta.getFormatMask() != null );
        builder.dateFormat( valueMeta.getDateFormat() );
      }
      fields.add( builder.build() );
    }
    return fields;
  }

  protected static String msg( String key, Object... args ) {
    return BaseMessages.getString( TypeMapper.class, key, args );
  }

  /**
   * maps an array of values TO types applicable to spark SQL E.g., InetAddress objects are mapped to a byte array
   **/
  @Override public Object[] mapValuesTo( Object[] vals ) {
    preconditions( vals );

    Object[] objects = new Object[ formatFields.size() ];
    for ( FormatField formatField : formatFields ) {
      objects[ formatField.getSparkField().getColumnOrdinal() ] = typeToSparkCompatible(
        vals[ formatField.getPdiField().getColumnOrdinal() ],
        formatField );
    }
    return objects;
  }

  /**
   * maps an array of values FROM types applicable to spark SQL E.g. a java.sql.Timestamp from Spark SQL may be mapped
   * to java.util.Date
   **/
  @Override public Object[] mapValuesFrom( StructType schema, Object[] vals ) {
    preconditions( vals );

    StructField[] structFields = schema.fields();
    return IntStream.range( 0, formatFields.size() )
      .mapToObj(
        index -> sparkToPdiConversion( vals[ getSparkIndex( index ) ],
          structFields[ getSparkIndex( index ) ].dataType(),
          formatFields.get( index ) ) )
      .collect( Collectors.toList() ).toArray();
  }

  private int getSparkIndex( int pdiIndex ) {
    return formatFields.get( pdiIndex ).getSparkField().getColumnOrdinal();
  }

  /**
   * Returns a StructType with schema corresponding to rowMeta
   **/
  @Override public StructType schema() {

    final StructType structType = getStructType(); //getSparkTypeMap() );
    LOG.debug( "Schema:  " + structType );
    return structType;
  }

  /**
   * Returns a StructType with schema corresponding to rowMeta. Differs from the above in that it treats Dates and
   * Timestamps as Strings when reading in to avoid formatting issues.
   **/
  @Override public StructType schemaForRead() {
    throw new UnsupportedOperationException();
  }

  protected Object sparkToPdiConversion( Object value, DataType sparkSqlType, FormatField formatField ) {
    Object toRet = sparkToStaging( value, sparkSqlType, formatField );
    toRet = stagingToPdi( toRet, formatField );
    return toRet;
  }

  protected Object sparkToStaging( Object value, DataType sparkSqlType, FormatField formatField ) {
    Object toRet = value;

    if ( value == null ) {
      return null;
    }
    if ( sparkSqlType == FloatType ) {
      toRet = Double.valueOf( toRet.toString() ); // pdi does not have float
    } else {
      if ( sparkSqlType == IntegerType ) {
        toRet = new Long( (Integer) toRet );
      }
    }
    if ( isDate( formatField.getStagingField().getType() ) ) {
      toRet = handleDate( sparkSqlType, value, formatField.getStagingField() );
    } else if ( formatField.getStagingField().getType() == TYPE_INET ) {
      toRet = handleAddress( sparkSqlType, value, formatField.getStagingField() );
    }
    return toRet;
  }

  private Object stagingToPdi( Object value, FormatField formatField ) {
    Object toRet = value;
    // Field has been converted to staging type, now convert to pdi type desired
    int pdiType = formatField.getPdiField().getType();
    int stageType = formatField.getStagingField().getType();
    if ( stageType != pdiType ) {
      try {
        valueMetaConverter.setDatePattern( formatField.getPdiField().getDateFormat() );
        toRet = valueMetaConverter.convertFromSourceToTargetDataType( stageType, pdiType, toRet );

        if ( TYPE_INET == pdiType && null != toRet ) {
          toRet = ( (InetAddress) toRet ).getAddress();
        }
      } catch ( ValueMetaConversionException e ) {
        LOG.error( "Could not convert from Staging Pdi type to final Pdi type", e );
      }
    }
    return toRet;
  }

  private Object typeToSparkCompatible( Object object, FormatField formatField ) {
    if ( object == null && formatField.getStagingField().isNullable() ) {
      return null;
    }
    Object result = getStagedValue( object, formatField );

    return Optional.ofNullable( formatField.getSparkField().getObjectConverter() )
      .orElse( o -> o )
      .apply( result );
  }

  private Object getStagedValue( Object object, FormatField formatField ) {
    Object result = object;
    if ( result == null ) {
      result = nullValToDefault( formatField.getPdiField() );
    }
    int pdiType = formatField.getPdiField().getType();
    int stageType = formatField.getStagingField().getType();

    if ( TYPE_INET == pdiType ) {
      try {
        result = InetAddress.getByAddress( (byte[]) result );
      } catch ( UnknownHostException e ) {
        LOG.error( "Could not convert to Staging Pdi type.", e );
      }
    }

    if ( ( pdiType != stageType )
      || ( ( stageType == ValueMetaInterface.TYPE_NUMBER ) && ( formatField.getStagingField().getPrecision() > 0 ) ) ) {
      try {
        valueMetaConverter.setPrecision( formatField.getStagingField().getPrecision() );
        valueMetaConverter.setDatePattern( formatField.getStagingField().getDateFormat() );


        result = valueMetaConverter.convertFromSourceToTargetDataType( pdiType, stageType, result );
      } catch ( ValueMetaConversionException e ) {
        LOG.error( "Could not convert to Staging Pdi type.", e );
      }
    }
    return result;
  }

  private Object nullValToDefault( Field field ) {
    try {
      ValueMetaInterface valueMetaBase =
        ValueMetaFactory.createValueMeta(
          field.getName(), field.getType(), field.getLength(), field.getPrecision() );

      ValueMetaString stringValueMeta = new ValueMetaString();
      if ( isDate( field.getType() ) ) {
        valueMetaBase.setConversionMask( field.getDateFormat().toPattern() );
        stringValueMeta.setConversionMask( field.getDateFormat().toPattern() );
      }

      return valueMetaBase.convertDataFromString(
        field.getIfNull().toString(), stringValueMeta, null, null,
        ValueMetaInterface.TRIM_TYPE_BOTH );
    } catch ( KettlePluginException | KettleValueException e ) {
      throw new SparkEngineException( e );
    }
  }

  private void preconditions( Object[] vals ) {
    Preconditions.checkNotNull( formatFields );
    Preconditions.checkNotNull( vals );
  }

  private Date handleDate( DataType sparkSqlType, Object value, Field field ) {
    // Kettle's Date uses java.util.Date, which allows for time down to millis.
    // Because of this, TimestampType is expected here (not DateType),
    // otherwise time truncation could occur.  StringType is also allowed, so
    // arbitrary formats can be parsed.

    if ( sparkSqlType == TimestampType ) {
      return (Timestamp) value;
    } else if ( sparkSqlType == StringType ) {
      return parseDate( (String) value, field );
    }
    throw new SparkEngineException( msg(
      "ERROR.Unexpected_Type", sparkSqlType, ValueMetaBase.getTypeDesc( field.getType() ), field.getName() ) );
  }

  private InetAddress handleAddress( DataType sparkSqlType, Object value, Field field ) {
    try {
      if ( sparkSqlType == BinaryType ) {
        return value == null ? null : InetAddress.getByAddress( (byte[]) value );
      }
    } catch ( UnknownHostException e ) {
      throw new SparkEngineException( e.getMessage() );
    }
    throw new SparkEngineException( msg(
      "ERROR.Unexpected_Type", sparkSqlType, ValueMetaBase.getTypeDesc( field.getType() ), field.getName() ) );
  }

  public boolean isDate( int kettleType ) {
    return kettleType == TYPE_DATE || kettleType == TYPE_TIMESTAMP;
  }

  private Date parseDate( String value, Field field ) {
    try {
      return field.getDateFormat().parse( value );
    } catch ( ParseException e ) {
      throw new SparkEngineException( e );
    }
  }

  private StructType getStructType() {
    List<StructField> structFields =
      formatFields.stream()
        .map( formatField -> DataTypes.createStructField(
          formatField.getSparkField().getName(), getSparkType( formatField ),
          formatField.getSparkField().isNullable() ) )
        .collect( Collectors.toList() );

    return DataTypes.createStructType( structFields );
  }
}
