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

package com.pentaho.di.engine.spark.impl.functions.ops.functions;

import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.spi.KettleRow;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.ValueMetaInterface;
import scala.Tuple4;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

public class Tuple4ToKettleRowFunction implements MapPartitionsFunction<Tuple4, Row> {
  private static final long serialVersionUID = -7630839442571937577L;
  transient StructType structType;
  private List<String> fieldNames;
  private List<Integer> fieldTypes;
  private MetricsAccumulator metricsAccumulator;

  public Tuple4ToKettleRowFunction( RowMeta rowMeta, MetricsAccumulator metricsAccumulator ) {
    List<ValueMetaInterface> valueMetaList = rowMeta.getValueMetaList();
    fieldNames = new ArrayList<>( valueMetaList.size() );
    fieldTypes = new ArrayList<>( valueMetaList.size() );
    for ( ValueMetaInterface vmi : valueMetaList ) {
      //these lists must remain parallel and in the same order as in the row meta
      fieldNames.add( vmi.getName() );
      fieldTypes.add( vmi.getType() );
    }
    this.metricsAccumulator = metricsAccumulator;
  }

  @Override public Iterator<Row> call( Iterator<Tuple4> messageIterator ) {
    // Cache the structType to limit object creation
    if ( null == structType ) {
      List<StructField> structFields = new ArrayList<>( fieldNames.size() );
      for ( int i = 0; i < fieldNames.size(); i++ ) {
        structFields.add( DataTypes.createStructField(
          fieldNames.get( i ),
          fieldTypes.get( i ).equals( ValueMetaInterface.TYPE_STRING ) ? DataTypes.StringType : DataTypes.BinaryType,
          true ) );
      }
      structType = DataTypes.createStructType( structFields );
    }

    return new Iterator<Row>() {
      @Override public boolean hasNext() {
        return messageIterator.hasNext();
      }

      @Override public Row next() {
        metricsAccumulator.addRowIn();
        return toKettleRow( messageIterator.next() );
      }
    };
  }

  private Row toKettleRow( Tuple4<String, String, String, Object> message ) {
    Object[] values = new Object[] {
      message._4(),
      message._3(),
      message._2(),
      message._1()
    };

    return new KettleRow( structType, values );
  }
}
