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

package com.pentaho.di.engine.spark.hbase.functions;

import com.google.common.collect.ImmutableMap;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.hbase.util.MappingToRowMetaConverter;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.spi.ConfigurableFunction;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.SerializableStepMeta;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.spark.api.java.function.Function;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructType;
import org.pentaho.big.data.kettle.plugins.hbase.input.HBaseInputMeta;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.hadoop.shim.api.hbase.meta.HBaseValueMetaInterface;
import scala.Tuple2;

import java.io.Serializable;
import java.util.Map;

public class InputMapFunction extends ConfigurableFunction<Tuple2<ImmutableBytesWritable, Result>, Row>
  implements Function<Tuple2<ImmutableBytesWritable, Result>, Row> {

  private static final Class<?> PKG = InputMapFunction.class;
  private static final String DECODE_ERROR = "InputMapFunction.DecodeError";
  private static final String ROW_COLUMN_META_SER = "InputMapFunction-meta";
  private static final String ROW_COLUMN_METRICS_SER = "InputMapFunction-metrics";

  private transient StepMeta stepMeta;
  private transient MetricsAccumulator metricsAccumulator;
  private transient RowMeta rowMeta;
  private transient StructType schema;

  public InputMapFunction() {
    super( null );
  }

  public InputMapFunction( String operationUuid, StepMeta stepMeta, MetricsAccumulator metricsAccumulator ) {
    super( operationUuid );
    this.stepMeta = stepMeta;
    this.metricsAccumulator = metricsAccumulator;
  }

  @Override
  protected Row callFunction( Tuple2<ImmutableBytesWritable, Result> tuple ) throws Exception {
    return toKettleRow( tuple );
  }

  private Row toKettleRow( Tuple2<ImmutableBytesWritable, Result> tuple ) {
    Object[] values = null;

    // Cache values so these aren't created on a per row basis
    if ( null == rowMeta ) {
      rowMeta = (RowMeta) MappingToRowMetaConverter.getRowMetaFromMappings(
        MetaHelper.getTypedStepMeta( this.stepMeta, HBaseInputMeta.class ).getMapping()
      );
    }

    if ( null == schema ) {
      schema = new StructTypeMapper( rowMeta ).schema();
    }

    metricsAccumulator.addRowIn();

    if ( !rowMeta.isEmpty() ) {
      /**
       * Init Kettle Row Objects
       */
      values = new Object[ rowMeta.getValueMetaList().size() ];

      /**
       * Pull the HBase Row off the pair RDDs tuple
       */
      Result r = tuple._2;

      int count = 1;

      /**
       * Convert all value meta objects into arrays of headers
       * add values.  Raw Byte values are decoded by the HBaseValueMetaImpl
       */
      try {
        for ( ValueMetaInterface v : rowMeta.getValueMetaList() ) {
          HBaseValueMetaInterface hbvm = (HBaseValueMetaInterface) v;
          if ( hbvm.isKey() ) {
            values[ 0 ] = hbvm.decodeColumnValue( r.getRow() );
          } else {
            values[ count ] = hbvm.decodeColumnValue(
              r.getValue( Bytes.toBytes( hbvm.getColumnFamily() ), Bytes.toBytes( hbvm.getColumnName() ) ) );
            count++;
          }
        }

      } catch ( KettleException ex ) {
        metricsAccumulator.addRowError();
        throw new SparkEngineException( BaseMessages.getString( PKG, DECODE_ERROR, ex.getMessage() ) );
      }

      metricsAccumulator.addRowOut();

      /**
       * Create a kettle row with alias
       * column headers and values from HBase
       */
      return new KettleRow( schema, values );
    }

    //add row error if no mapping was available
    metricsAccumulator.addRowError();
    return new KettleRow( schema, values );
  }

  @Override
  protected Map<String, Serializable> getFunctionConfig() {
    return ImmutableMap.of(
      ROW_COLUMN_META_SER, new SerializableStepMeta( stepMeta ),
      ROW_COLUMN_METRICS_SER, metricsAccumulator
    );
  }

  @Override
  protected void setFunctionConfig( String s, Serializable serializable ) {
    switch ( s ) {
      case ROW_COLUMN_META_SER:
        stepMeta = ( (SerializableStepMeta) serializable ).getStepMeta();
        break;
      case ROW_COLUMN_METRICS_SER:
        metricsAccumulator = (MetricsAccumulator) serializable;
        break;
      default:
        // No-Op
        break;
    }
  }
}
