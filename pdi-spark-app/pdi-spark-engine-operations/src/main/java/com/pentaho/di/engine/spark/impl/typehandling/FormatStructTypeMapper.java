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
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.row.value.ValueMetaBase;
import org.pentaho.hadoop.shim.api.format.IFormatInputField;
import org.pentaho.hadoop.shim.api.format.IFormatOutputField;

import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;


/**
 * An implementation of TypeMapper which converts values to and from spark sql StructType values and supports retrieval
 * of spark sql schemas.
 */
public class FormatStructTypeMapper extends SparkTypeMapper {

  static final long serialVersionUID = -687001492234005033L;
  private static final String ERROR_NO_MATCH_INPUT = "ERROR.No_Matching_Input";
  protected IFormatDataTypeProvider iFormatDataTypeProvider;

  public FormatStructTypeMapper() {
  }

  /**
   * Creates the FormatField for output that fully describes the conversion that needs to take place
   */
  protected List<FormatField> generateOutputFormatFields( List<? extends IFormatOutputField> formatOutputFields,
                                                          List<Field> incomingPdiFields,
                                                          boolean allowSettingNullable ) {
    formatFields = new ArrayList<>();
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

      //Get the FormatDataType for this Orc field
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

  protected List<FormatField> generateInputFormatFields( IFormatInputField[] formatInputFields,
                                                         StructType schema ) {

    return generateInputFormatFields( Arrays.asList( (IFormatInputField[]) formatInputFields ), schema );
  }

  /**
   * Creates the FormatFields for input that fully describes the conversion that needs to take place
   */
  protected List<FormatField> generateInputFormatFields( List<? extends IFormatInputField> formatInputFields,
                                                         StructType schema ) {
    formatFields = new ArrayList<>();
    StructField[] structFields = schema.fields();
    int inputColumnOrdinal = 0;

    for ( IFormatInputField field : formatInputFields ) {
      //Get the Orc Field corresponding the field in the step's schema description
      int orcFileOrdinal = IntStream.range( 0, structFields.length )
        .filter( x -> structFields[ x ].name().equals( field.getFormatFieldName() ) )
        .findFirst()
        .orElseThrow( () -> new RuntimeException( msg( "ERROR.No_Matching_Input", field.getFormatFieldName() ) ) );

      //Get the FormatDataType for this Orc field
      IFormatDataType iFormatDataType =
        iFormatDataTypeProvider.getDataType( field.getFormatType() );

      Field sparkField = Field.FieldBuilder.builder()
        .path( field.getFormatFieldName() )
        .name( field.getPentahoFieldName() )
        .type( iFormatDataType.getSparkSqlType() )
        .columnOrdinal( orcFileOrdinal )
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
}
