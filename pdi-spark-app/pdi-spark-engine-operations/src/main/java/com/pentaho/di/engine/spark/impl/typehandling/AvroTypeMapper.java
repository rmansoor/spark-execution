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
import com.pentaho.di.engine.spark.api.IFormatDataType;
import com.pentaho.di.engine.spark.api.IFormatDataTypeProvider;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaBase;
import org.pentaho.di.trans.steps.avro.input.AvroInputField;
import org.pentaho.di.trans.steps.avro.input.IAvroInputField;
import org.pentaho.di.trans.steps.avro.input.IFormatInputField;
import org.pentaho.di.trans.steps.avro.output.AvroOutputField;
import org.pentaho.di.trans.steps.avro.output.IFormatOutputField;

import java.math.BigDecimal;
import java.sql.Date;
import java.text.SimpleDateFormat;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.IntPredicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.spark.sql.types.DataTypes.IntegerType;
import static org.apache.spark.sql.types.DataTypes.StringType;

/**
 * Avro type mapping doc from cloudera: {@url https://www.cloudera
 * .com/documentation/enterprise/5-11-x/topics/spark_avro.html
 * }
 */

/**
 * extending {@link SparkTypeMapper} instead of {@link FormatStructTypeMapper} due to the identically named but
 * different namespace interfaces {@link IFormatInputField} and {@link IFormatOutputField}
 * See BACKLOG-44476
 */
public class AvroTypeMapper extends SparkTypeMapper {
  //messages
  private static final String ERROR_NO_MATCH_INPUT = "ERROR.No_Matching_Input";

  IFormatDataTypeProvider iFormatDataTypeProvider;

  //Used For input
  public AvroTypeMapper( IAvroInputField[] avroInputFields, StructType schema,
                         Class<? extends IFormatDataType> dataTypeEnumeration ) {
    iFormatDataTypeProvider = new FormatDataTypeProvider( AvroSpec.DataType.class );
    generateInputFormatFields( Arrays.asList( (IFormatInputField[]) avroInputFields ), schema );
  }

  //Used for Output
  public AvroTypeMapper( RowMetaInterface avroInputFields,
                         List<AvroOutputField> avroOutputFields, boolean allowNullables,
                         Class<? extends IFormatDataType> dataTypeEnumeration ) {

    iFormatDataTypeProvider = new FormatDataTypeProvider( AvroSpec.DataType.class );

    //avroInputfields are the fields in the field list for the avro output step
    List<Field> incomingPdiFields = SparkTypeMapper.from( avroInputFields );
    generateOutputFormatFields( avroOutputFields, incomingPdiFields, allowNullables );
  }

  //On Avro input, convert the avro input fields to a Field List
  public static List<Field> from( List<AvroInputField> avroInputFields ) {
    List<Field> fields = avroInputFields.stream()
      .map( field -> Field.FieldBuilder.builder()
        .path( field.getAvroFieldName() )
        .name( field.getPentahoFieldName() )
        .type( field.getFormatType() )
        .build() )
      .collect( Collectors.toList() );
    return fields;
  }

  /**
   * Creates the FormatField for output that fully describes the conversion that needs to take place
   */
  protected List<FormatField> generateOutputFormatFields( List<? extends IFormatOutputField> formatOutputFields,
                                                          List<Field> incomingPdiFields,
                                                          boolean allowSettingNullable ) {
    formatFields = new ArrayList<FormatField>();
    int outputColumnOrdinal = 0;
    for ( IFormatOutputField formatOutputField : formatOutputFields ) {

      //Get the Pdi Field corresponding the field in the step's schema description
      Field correspondingPdiField = incomingPdiFields.stream()
        .filter( f -> f.getName().equals( formatOutputField.getPentahoFieldName() ) )
        .findFirst()
        .orElseThrow( () -> new SparkEngineException(
          msg( ERROR_NO_MATCH_INPUT, formatOutputField.getPentahoFieldName() ) ) );

      //Build the pdiField by taking the file in the rowMeta and adding default values
      Field pdiField = Field.FieldBuilder.builder()
        .field( correspondingPdiField )
        .nullable( allowSettingNullable && formatOutputField.getAllowNull() )
        .ifNull( formatOutputField.getDefaultValue() == null ? "" : formatOutputField.getDefaultValue() )
        .build();

      //Get the FormatDataType for this Avro field
      IFormatDataType iFormatDataType =
        iFormatDataTypeProvider.getDataType( formatOutputField.getFormatType() );

      // Determine the staging Pdi field type
      Field stagingPdiField = Field.FieldBuilder.builder()
        .name( formatOutputField.getPentahoFieldName() )
        .path( formatOutputField.getFormatFieldName() )
        .nullable( allowSettingNullable && formatOutputField.getAllowNull() )
        .ifNull( formatOutputField.getDefaultValue() == null ? "" : formatOutputField.getDefaultValue() )
        .type( iFormatDataType.getPdiType() )
        .precision( formatOutputField.getScale() )
        .length( formatOutputField.getPrecision() )
        .dateFormat( pdiField.getDateFormat() )
        .columnOrdinal( outputColumnOrdinal++ )
        .build();

      // Determine the final spark field
      Field sparkField = Field.FieldBuilder.builder()
        .name( formatOutputField.getFormatFieldName() )
        .path( formatOutputField.getFormatFieldName() )
        .nullable( allowSettingNullable && formatOutputField.getAllowNull() )
        .ifNull( formatOutputField.getDefaultValue() )
        .type( iFormatDataType.getSparkSqlType() )
        .precision( formatOutputField.getScale() )
        .length( formatOutputField.getPrecision() )
        .dateFormat( pdiField.getDateFormat() )
        .columnOrdinal( stagingPdiField.getColumnOrdinal() )
        .objectConverter( iFormatDataType.getSparkOutputConverter() )
        .build();

      formatFields.add( new FormatField( pdiField, stagingPdiField, sparkField ) );
    }

    return formatFields;
  }

  private int getPdiTypeFromHackedFieldName( String hackedFieldName ) {
    int startingIndex = hackedFieldName.indexOf( "_delimiter_" ) + "_delimiter".length() + 1;
    String tmpString = hackedFieldName.substring( startingIndex );

    int endingIndex = tmpString.indexOf( "_delimiter_" );
    tmpString = tmpString.substring( 0, endingIndex );

    return Integer.parseInt( tmpString );
  }

  public int convertToAvroType( int pdiType ) {

    switch ( pdiType ) {
      case ValueMetaInterface.TYPE_INET:
      case ValueMetaInterface.TYPE_STRING:
        return AvroSpec.DataType.STRING.getId();
      case ValueMetaInterface.TYPE_TIMESTAMP:
        return AvroSpec.DataType.LONG.getId();
      case ValueMetaInterface.TYPE_BINARY:
        return AvroSpec.DataType.BYTES.getId();
      case ValueMetaInterface.TYPE_BIGNUMBER:
        return AvroSpec.DataType.DOUBLE.getId();
      case ValueMetaInterface.TYPE_BOOLEAN:
        return AvroSpec.DataType.BOOLEAN.getId();
      case ValueMetaInterface.TYPE_DATE:
        return AvroSpec.DataType.INTEGER.getId();
      case ValueMetaInterface.TYPE_INTEGER:
        return AvroSpec.DataType.LONG.getId();
      case ValueMetaInterface.TYPE_NUMBER:
        return AvroSpec.DataType.DOUBLE.getId();
      default:
        return AvroSpec.DataType.NULL.getId();
    }
  }

  /**
   * Creates the FormatFields for input that fully describes the conversion that needs to take place
   */
  protected List<FormatField> generateInputFormatFields( List<? extends IFormatInputField> formatInputFields,
                                                         StructType schema ) {
    formatFields = new ArrayList<FormatField>();
    StructField[] structFields = schema.fields();
    boolean isLegacyAvroFile = ( structFields.length > 0 ) && structFields[ 0 ].name().contains( "_delimiter_" );
    boolean isLegacyFieldNames =
      ( formatInputFields.size() > 0 ) && formatInputFields.get( 0 ).getFormatFieldName().contains( "_delimiter_" );
    int inputColumnOrdinal = 0;

    for ( IFormatInputField field : formatInputFields ) {
      int avroFileOrdinal = -1;

      IntPredicate filterTest = null;
      if ( isLegacyAvroFile == isLegacyFieldNames ) {
        filterTest = x -> structFields[ x ].name().equals( field.getFormatFieldName() );
      } else if ( isLegacyAvroFile ) {
        filterTest = x -> structFields[ x ].name().substring( 0, structFields[ x ].name().indexOf( "_delimiter_" ) )
          .equals( field.getFormatFieldName() );
      }

      //Get the Avro Field corresponding to the field in the step's schema description
      avroFileOrdinal = IntStream.range( 0, structFields.length )
        .filter( filterTest )
        .findFirst()
        .orElseThrow( () -> new RuntimeException( msg( "ERROR.No_Matching_Input", field.getFormatFieldName() ) ) );

      //Get the FormatDataType for this Avro field
      IFormatDataType iFormatDataType;
      int avroType = -1;
      if ( isLegacyAvroFile ) {
        avroType = convertToAvroType( getPdiTypeFromHackedFieldName( structFields[ avroFileOrdinal ].name() ) );
      } else {
        avroType = field.getFormatType();
      }

      iFormatDataType = iFormatDataTypeProvider.getDataType( avroType );

      Field sparkField = Field.FieldBuilder.builder()
        .path( field.getFormatFieldName() )
        .name( field.getPentahoFieldName() )
        .type( avroType )
        .columnOrdinal( avroFileOrdinal )
        .build();

      Field stagingPdiField = Field.FieldBuilder.builder()
        .path( field.getFormatFieldName() )
        .name( field.getPentahoFieldName() )
        .type( iFormatDataType.getPdiType() )
        .columnOrdinal( inputColumnOrdinal )
        .build();

      SimpleDateFormat dateFormat = new SimpleDateFormat( ValueMetaBase.DEFAULT_DATE_FORMAT_MASK );
      String stringFormat = field.getStringFormat();
      if ( ( stringFormat != null ) && ( stringFormat.trim().length() > 0 ) ) {
        dateFormat = new SimpleDateFormat( stringFormat );
      }
      Field pdiField = Field.FieldBuilder.builder()
        .path( field.getFormatFieldName() )
        .name( field.getPentahoFieldName() )
        .type( field.getPentahoType() )
        .columnOrdinal( inputColumnOrdinal )
        .dateFormat( dateFormat )
        .build();

      inputColumnOrdinal++;
      formatFields.add( new FormatField( pdiField, stagingPdiField, sparkField ) );
    }

    return formatFields;
  }

  /**
   * @see <a href ="https://www.cloudera.com/documentation/enterprise/5-11-x/topics/spark_avro.html"> Avro/Spark type
   * mapping</a>
   */
  protected Object sparkToStaging( Object value, DataType sparkSqlType, FormatField formatField ) {
    // see link in class javadoc for info on conversions used here.
    Object retVal;
    if ( value == null ) {
      return null;
    }
    if ( isDate( formatField.getPdiField().getType() ) ) {
      if ( sparkSqlType == IntegerType ) {
        // Avro stores dates as integers (number of days since 1/1/1970)
        LocalDate localDate = LocalDate.ofEpochDay( 0 ).plusDays( (Integer) value );
        long time = Date.from( localDate.atStartOfDay( ZoneId.systemDefault() ).toInstant() ).getTime();
        return new Date( time );
      } else {
        // Avro internally stores timestamp as a long
        retVal = value;
      }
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
