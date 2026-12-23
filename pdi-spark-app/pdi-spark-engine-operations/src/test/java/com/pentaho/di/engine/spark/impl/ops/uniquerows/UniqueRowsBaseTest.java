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

package com.pentaho.di.engine.spark.impl.ops.uniquerows;

import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.row.RowMetaInterface;

import java.sql.Timestamp;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

import static org.mockito.Mockito.mock;

abstract class UniqueRowsBaseTest extends BaseSparkTest {

  Dataset<Row> getInputKettleRowData( RowMetaInterface rowMeta ) throws ParseException {
    SimpleDateFormat format = new SimpleDateFormat( "MM-dd-yy" );

    StructType structType = new StructTypeMapper( rowMeta ).schema();

    return sparkSession.createDataFrame( Arrays.asList(
        RowFactory.create( "Vim", 999L, "a", new Timestamp( format.parse( "01-01-11" ).getTime() ) ),
        RowFactory.create( "vim", 1L, "a", new Timestamp( format.parse( "01-02-12" ).getTime() ) ),
        RowFactory.create( "emacs", 3L, "a", null ),
        RowFactory.create( "Intellij", 38L, "a", new Timestamp( format.parse( "05-19-88" ).getTime() ) ),
        RowFactory.create( "netbeans", 5L, "a", new Timestamp( format.parse( "09-12-14" ).getTime() ) ),
        RowFactory.create( "Intellij", 22L, "b", new Timestamp( format.parse( "08-22-19" ).getTime() ) ),
        RowFactory.create( "eclipse", 23L, "b", new Timestamp( format.parse( "09-12-14" ).getTime() ) ) ),
      structType );
  }

  Dataset<Row> getExpectedOutputKettleRowData( RowMetaInterface rowMeta ) throws ParseException {
    SimpleDateFormat format = new SimpleDateFormat( "MM-dd-yy" );

    StructType structType = new StructTypeMapper( rowMeta ).schema();

    return sparkSession.createDataFrame( Arrays.asList(
        RowFactory.create( "Vim", 999L, "a", new Timestamp( format.parse( "01-01-11" ).getTime() ) ),
        RowFactory.create( "Intellij", 22L, "b", new Timestamp( format.parse( "08-22-19" ).getTime() ) ) ),
      structType );
  }

  Set<SparkOperation> createOutputList( int numOfOutputs ) {
    Set<SparkOperation> opList = new HashSet<>();

    if ( numOfOutputs <= 0 ) {
      return opList;
    }

    for ( int i = 0; i < numOfOutputs; i++ ) {
      SparkOperation sparkOp = mock( SparkOperation.class );
      opList.add( sparkOp );
    }
    return opList;
  }
}
