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

import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.Before;
import org.junit.Test;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.value.ValueMetaDate;

import java.sql.Date;

import static org.junit.Assert.assertTrue;

public class FileOutputStructTypeMapperTest {
  private FileOutputStructTypeMapper underTestMapper;

  @Before
  public void setup() {
    underTestMapper = new FileOutputStructTypeMapper( stubRowMeta() );
  }

  @Test
  public void typeConversionTest() {
    Object[] converted = underTestMapper.mapValuesFrom( stubStructType(), stubValues() );

    assertTrue( converted[ 0 ] instanceof String );
    //assertTrue( converted[1] instanceof String );
  }

  private RowMeta stubRowMeta() {
    RowMeta rowMeta = new RowMeta();

    rowMeta.addValueMeta( new ValueMetaDate( "DateMeta" ) );
    //rowMeta.addValueMeta( new ValueMetaTimestamp( "TimeMeta" ) );

    return rowMeta;
  }

  private StructType stubStructType() {
    return new StructType( new StructField[] {
      new StructField( "DateField", DataTypes.DateType, true, Metadata.empty() ),
      //TODO: test this once post 9.0 once timestamps are discussed
      //new StructField( "TimestampField", DataTypes.TimestampType, true, Metadata.empty() )
    } );
  }

  private Object[] stubValues() {
    return new Object[] {
      new Date( 0 ),
      //new Timestamp( 0 )
    };
  }
}
