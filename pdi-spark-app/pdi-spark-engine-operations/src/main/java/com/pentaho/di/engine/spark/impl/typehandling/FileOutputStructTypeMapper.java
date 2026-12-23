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
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.row.RowMetaInterface;

import java.sql.Date;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.pentaho.di.core.row.ValueMetaInterface.TYPE_DATE;

public class FileOutputStructTypeMapper extends StructTypeMapper {
  public FileOutputStructTypeMapper( RowMetaInterface rowMeta ) {
    super( rowMeta );
  }

  /**
   * maps an array of values FROM types applicable to spark SQL E.g. a java.sql.Timestamp from Spark SQL may be mapped
   * to java.util.Date
   **/
  @Override public Object[] mapValuesFrom( StructType schema, Object[] vals ) {
    preconditions( vals );
    Preconditions.checkArgument( vals.length == schema.fields().length );

    StructField[] structFields = schema.fields();
    return IntStream.range( 0, structFields.length )
      .mapToObj(
        index -> typeToKettleFormat( vals[ index ],
          outputFields.get( index ) ) )
      .collect( Collectors.toList() ).toArray();
  }

  private Object typeToKettleFormat( Object value, Field field ) {
    Object toRet = value;

    if ( field.getType() == TYPE_DATE ) {
      toRet = field.getDateFormat().format( (Date) value );
    }

    return toRet;
  }
}
