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
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.spi.ConfigurableFunction;
import com.pentaho.di.engine.spark.spi.RowUtil;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.SerializableStepMeta;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.spark.api.java.function.PairFunction;
import org.apache.spark.sql.Row;
import org.pentaho.big.data.kettle.plugins.hbase.meta.AELHBaseValueMetaImpl;
import org.pentaho.big.data.kettle.plugins.hbase.output.HBaseOutputMeta;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.hadoop.shim.api.hbase.mapping.Mapping;
import scala.Tuple2;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

public class OutputMapFunction extends ConfigurableFunction<Row, Tuple2<ImmutableBytesWritable, Put>>
  implements PairFunction<Row, ImmutableBytesWritable, Put> {

  private static final Class<?> PKG = OutputMapFunction.class;
  private static final String ENCODE_ERROR = "OutputMapFunction.EncodeError";
  private static final String META = "OutputMapFunction-meta";
  private static final String METRICS = "OutputMapFunction-metrics";

  private Mapping mapping;
  private HBaseOutputMeta outputMeta;

  private transient StepMeta stepMeta;
  private transient MetricsAccumulator metricsAccumulator;

  public OutputMapFunction() {
    super( null );
  }

  public OutputMapFunction( StepMeta stepMeta, MetricsAccumulator metricsAccumulator ) {
    super( null );
    this.stepMeta = stepMeta;
    this.metricsAccumulator = metricsAccumulator;
  }

  @Override
  protected Tuple2<ImmutableBytesWritable, Put> callFunction( Row row ) throws Exception {
    this.outputMeta = MetaHelper.getTypedStepMeta( stepMeta, HBaseOutputMeta.class );
    this.mapping = outputMeta.getMapping();

    /**
     * Get the step meta from the prev step -
     * This is required to do type conversions by giving a context
     * of input and required type so ValueMeta can do conversion
     */
    RowMetaInterface prevStepMeta = stepMeta.getParentTransMeta().getPrevStepFields( stepMeta.getName() );

    //create maps of input columns and value metas
    Map<String, Object> columnMap = convertRowToMap( row );
    Map<String, ValueMetaInterface> inputColumnMap =
      prevStepMeta.getValueMetaList().stream().collect( Collectors.toMap( v -> v.getName(), v -> v ) );

    metricsAccumulator.addRowIn();
    if ( mapping != null ) {

      /**
       * Convert mapping meta data into a ValueMeta
       * in order to encode value as a column value
       */
      AELHBaseValueMetaImpl rowKey =
        new AELHBaseValueMetaImpl( true, mapping.getKeyName(), null, null, mapping.getMappingName(),
          mapping.getTableName() );
      rowKey.setHBaseTypeFromString( mapping.getKeyType().toString() );

      try {
        /**
         * Create new Put with rowKey value -
         * All encodeColumnValue calls require the
         * ValueMetaInterface of the incoming type in
         * order to do conversion BACKLOG-26151
         */
        Put p = new Put( rowKey
          .encodeColumnValue( columnMap.get( mapping.getKeyName() ), inputColumnMap.get( mapping.getKeyName() ) ) );

        /**
         * Loop through mapping's value meta and add to Put's column mappings
         */
        mapping.getMappedColumns()
          .forEach( ( k, v ) -> {
            try {
              p.addColumn(
                Bytes.toBytes( v.getColumnFamily() ),
                Bytes.toBytes( v.getColumnName() ),
                v.encodeColumnValue( columnMap.get( v.getAlias() ), inputColumnMap.get( v.getAlias() ) ) );
            } catch ( KettleException ex ) {
              throw new SparkEngineException( ex.getMessage() );
            }
          } );

        metricsAccumulator.addRowOut();
        return new Tuple2<>( new ImmutableBytesWritable(), p );
      } catch ( KettleException ex ) {
        metricsAccumulator.addRowError();
        throw new SparkEngineException( BaseMessages.getString( PKG, ENCODE_ERROR, ex.getMessage() ) );
      }
    }

    metricsAccumulator.addRowError();
    return null;
  }

  /**
   * Convert a Kettle Row into a HashMap for quick lookup while mapping
   *
   * @param row - Kettle Row
   * @return - Map of Row alias and Row Object
   */
  private Map<String, Object> convertRowToMap( Row row ) {
    int len = RowUtil.getColumnNames( row ).size();
    Map<String, Object> map = new HashMap<>( len );

    for ( int i = 0; i < len; i++ ) {
      map.put( RowUtil.getColumnNames( row ).get( i ), RowUtil.getObjects( row )[ i ] );
    }

    return map;
  }

  @Override
  protected Map<String, Serializable> getFunctionConfig() {
    return ImmutableMap.of(
      META, new SerializableStepMeta( stepMeta ),
      METRICS, metricsAccumulator
    );
  }

  @Override
  protected void setFunctionConfig( String s, Serializable serializable ) {
    switch ( s ) {
      case META:
        stepMeta = ( (SerializableStepMeta) serializable ).getStepMeta();
        break;
      case METRICS:
        metricsAccumulator = (MetricsAccumulator) serializable;
        break;
      default:
        // No-Op
        break;
    }
  }
}
