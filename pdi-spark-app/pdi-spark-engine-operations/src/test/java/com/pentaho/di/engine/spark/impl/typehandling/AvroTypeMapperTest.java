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

import com.google.common.collect.ImmutableList;
import org.junit.Test;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.value.ValueMetaBinary;
import org.pentaho.di.core.row.value.ValueMetaBoolean;
import org.pentaho.di.core.row.value.ValueMetaDate;
import org.pentaho.di.core.row.value.ValueMetaInteger;
import org.pentaho.di.core.row.value.ValueMetaNumber;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.di.trans.steps.avro.output.AvroOutputField;

import java.sql.Timestamp;
import java.text.DateFormat;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.List;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.core.IsEqual.equalTo;

public class AvroTypeMapperTest {
  static final String DATE_STRING = "2001/11/01 00:00:00.000";
  static final java.sql.Date DATE = java.sql.Date.valueOf( "2001-11-01" );
  AvroTypeMapper mapper;
  private DateFormat dateFormat = new SimpleDateFormat( "yyyy/MM/dd HH:mm:ss.SSS" );

  static RowMeta getTestRowMeta() {
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta( new ValueMetaBoolean( "inputNameBoolean" ) );
    rowMeta.addValueMeta( new ValueMetaString( "inputBooleanString" ) );
    rowMeta.addValueMeta( new ValueMetaString( "inputBooleanString2" ) );
    rowMeta.addValueMeta( new ValueMetaString( "inputNameString" ) );
    rowMeta.addValueMeta( new ValueMetaInteger( "inputNameInteger" ) );
    rowMeta.addValueMeta( new ValueMetaNumber( "inputNameNumber" ) );
    rowMeta.addValueMeta( new ValueMetaDate( "inputNameDate" ) );
    rowMeta.addValueMeta( new ValueMetaBinary( "inputNameBinary" ) );
    //rowMeta.addValueMeta( new ValueMetaBigNumber( "inputNameInteger" ) );
    return rowMeta;
  }

  @Test
  public void testDifferentOutputName() throws Exception {
    // tests using a different output name (path) from the input name
    // http://jira.pentaho.com/browse/BACKLOG-20785
    Date date = dateFormat.parse( DATE_STRING );
    Byte[] bytes = new Byte[] { 0x01, 0x02 };

    List<AvroOutputField> list = ImmutableList.of(
      field( "inputNameBoolean", "diffPathNameBoolean", AvroSpec.DataType.BOOLEAN.ordinal() ),
      field( "inputBooleanString", "diffPathBooleanString", AvroSpec.DataType.BOOLEAN.ordinal() ),
      field( "inputBooleanString2", "diffPathBooleanString2", AvroSpec.DataType.BOOLEAN.ordinal() ),
      field( "inputNameString", "diffPathNameString", AvroSpec.DataType.STRING.ordinal() ),
      field( "inputNameInteger", "diffPathNameIntegerInt", AvroSpec.DataType.INTEGER.ordinal() ),
      field( "inputNameInteger", "diffPathNameIntegerLong", AvroSpec.DataType.LONG.ordinal() ),
      field( "inputNameInteger", "diffPathNameIntegerFloat", AvroSpec.DataType.FLOAT.ordinal() ),
      field( "inputNameInteger", "diffPathNameIntegerDouble", AvroSpec.DataType.DOUBLE.ordinal() ),
      field( "inputNameNumber", "diffPathNameNumberInt", AvroSpec.DataType.INTEGER.ordinal() ),
      field( "inputNameNumber", "diffPathNameNumberLong", AvroSpec.DataType.LONG.ordinal() ),
      field( "inputNameNumber", "diffPathNameNumberFloat", AvroSpec.DataType.FLOAT.ordinal() ),
      field( "inputNameNumber", "diffPathNameNumberDouble", AvroSpec.DataType.DOUBLE.ordinal() ),
      field( "inputNameDate", "diffPathNameDate", AvroSpec.DataType.DATE.ordinal() ),
      field( "inputNameDate", "diffPathNameDateString", AvroSpec.DataType.STRING.ordinal() ),
      field( "inputNameDate", "diffPathNameDateTimestamp", AvroSpec.DataType.TIME_MILLIS.ordinal() ),
      field( "inputNameBinary", "diffPathNameBinary", AvroSpec.DataType.BYTES.ordinal() )
    );
    mapper = new AvroTypeMapper( getTestRowMeta(), list, true, AvroSpec.DataType.class );
    Object[] result =
      mapper.mapValuesTo( new Object[] { true, "true", "false", "string val", 1010L, 12345.123456789D, date, bytes } );
    assertThat( result, equalTo( new Object[] { true, true, false, "string val", 1010, 1010L, 1010.0F, 1010.0D, 12345,
      12345L, 12345.123F, 12345.123456789D, DATE, DATE_STRING, new Timestamp( date.getTime() ), bytes } ) );
    assertThat( mapper.schema().treeString(), equalTo(
      "root\n"
        + " |-- diffPathNameBoolean: boolean (nullable = true)\n"
        + " |-- diffPathBooleanString: boolean (nullable = true)\n"
        + " |-- diffPathBooleanString2: boolean (nullable = true)\n"
        + " |-- diffPathNameString: string (nullable = true)\n"
        + " |-- diffPathNameIntegerInt: integer (nullable = true)\n"
        + " |-- diffPathNameIntegerLong: long (nullable = true)\n"
        + " |-- diffPathNameIntegerFloat: float (nullable = true)\n"
        + " |-- diffPathNameIntegerDouble: double (nullable = true)\n"
        + " |-- diffPathNameNumberInt: integer (nullable = true)\n"
        + " |-- diffPathNameNumberLong: long (nullable = true)\n"
        + " |-- diffPathNameNumberFloat: float (nullable = true)\n"
        + " |-- diffPathNameNumberDouble: double (nullable = true)\n"
        + " |-- diffPathNameDate: date (nullable = true)\n"
        + " |-- diffPathNameDateString: string (nullable = true)\n"
        + " |-- diffPathNameDateTimestamp: void (nullable = true)\n"
        + " |-- diffPathNameBinary: binary (nullable = true)\n"
    ) );

  }

  private AvroOutputField field( String name, String path, int type ) {
    AvroOutputField field = new AvroOutputField();
    field.setPentahoFieldName( name );
    field.setFormatFieldName( path );
    field.setFormatType( type );
    field.setAllowNull( true );
    return field;
  }

}
