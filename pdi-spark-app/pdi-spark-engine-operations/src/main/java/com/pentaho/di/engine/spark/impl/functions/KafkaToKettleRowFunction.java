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

package com.pentaho.di.engine.spark.impl.functions;

import com.google.common.collect.ImmutableMap;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.spi.ConfigurableFunction;
import com.pentaho.di.engine.spark.spi.FunctionIterator;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.util.SerializableStepMeta;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.streaming.common.BaseStreamStepMeta;

import java.io.Serializable;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;

public class KafkaToKettleRowFunction<K, V> extends ConfigurableFunction<Iterator<ConsumerRecord<K, V>>, Iterator<Row>>
  implements FlatMapFunction<Iterator<ConsumerRecord<K, V>>, Row> {
  private static final LogChannelInterface LOG = new LogChannel( KafkaToKettleRowFunction.class );
  private static final Class<?> PKG = KafkaToKettleRowFunction.class;
  private static final long serialVersionUID = 8124440930068633661L;

  // Message keys
  private static final String MSG_INITIALIZING_FUNCTION = "KafkaToKettleRowFunction.InitializingFunction";
  private static final String MSG_CONFIGURATION = "KafkaToKettleRowFunction.Configuration";
  private static final String MSG_STEP_NAME = "KafkaToKettleRowFunction.StepName";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED = "KafkaToKettleRowFunction.MetricsAccumulatorConfigured";
  private static final String MSG_INITIALIZATION_COMPLETED = "KafkaToKettleRowFunction.InitializationCompleted";
  private static final String MSG_INITIALIZING_PROCESSING = "KafkaToKettleRowFunction.InitializingProcessing";
  private static final String MSG_BUILDING_SCHEMA = "KafkaToKettleRowFunction.BuildingSchema";
  private static final String MSG_SCHEMA_CREATED = "KafkaToKettleRowFunction.SchemaCreated";
  private static final String MSG_SCHEMA_FIELD_NAMES = "KafkaToKettleRowFunction.SchemaFieldNames";
  private static final String MSG_CREATING_ITERATOR = "KafkaToKettleRowFunction.CreatingIterator";
  private static final String MSG_CONVERTING_RECORD = "KafkaToKettleRowFunction.ConvertingRecord";
  private static final String MSG_GETTING_FUNCTION_CONFIG = "KafkaToKettleRowFunction.GettingFunctionConfig";
  private static final String MSG_FUNCTION_CONFIG_CREATED = "KafkaToKettleRowFunction.FunctionConfigCreated";
  private static final String MSG_SETTING_FUNCTION_CONFIG = "KafkaToKettleRowFunction.SettingFunctionConfig";
  private static final String MSG_STEP_META_CONFIGURED = "KafkaToKettleRowFunction.StepMetaConfigured";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED2 = "KafkaToKettleRowFunction.MetricsAccumulatorConfigured2";
  private static final String MSG_IGNORING_UNKNOWN_KEY = "KafkaToKettleRowFunction.IgnoringUnknownKey";

  private transient StepMeta stepMeta;
  private MetricsAccumulator metricsAccumulator;
  private transient StructType schema;

  public KafkaToKettleRowFunction() {
    super( null );
  }

  public KafkaToKettleRowFunction( String operationUuid, StepMeta stepMeta,
                                   MetricsAccumulator metricsAccumulator ) {
    super( operationUuid );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZING_FUNCTION,
                  stepMeta.getName(), operationUuid ) );

    this.stepMeta = stepMeta;
    this.metricsAccumulator = metricsAccumulator;

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_NAME, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED, metricsAccumulator != null ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZATION_COMPLETED, stepMeta.getName() ) );
  }

  @Override
  protected Iterator<Row> callFunction( Iterator<ConsumerRecord<K, V>> rowIterator ) throws Exception {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INITIALIZING_PROCESSING ) );

    if ( null == schema ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_BUILDING_SCHEMA ) );
      RowMetaInterface rowMeta = ( (BaseStreamStepMeta) stepMeta.getStepMetaInterface() )
        .getRowMeta( stepMeta.getName(), stepMeta.getParentTransMeta() );
      schema = new StructTypeMapper( rowMeta ).schema();
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_SCHEMA_CREATED, schema.fields().length ) );
      LOG.logDebug( BaseMessages.getString( PKG, MSG_SCHEMA_FIELD_NAMES, String.join( ", ", schema.fieldNames() ) ) );
    }

    LOG.logDebug( BaseMessages.getString( PKG, MSG_CREATING_ITERATOR ) );

    return new FunctionIterator<Row>( getOperationUuid() ) {

      @Override
      public boolean hasNext() {
        return rowIterator.hasNext();
      }

      @Override
      protected Row nextObject() throws Exception {

        metricsAccumulator.addRowIn();
        return toKettleRow( rowIterator.next(), schema );
      }
    };
  }

  private Row toKettleRow( ConsumerRecord row, StructType schema ) {
    if ( LOG.isRowLevel() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CONVERTING_RECORD,
                       row.key(), row.topic(), row.partition(), row.offset(), row.timestamp() ) );
    }

    Object[] values = new Object[] {
      row.key(),
      row.value(),
      row.topic(),
      (long) row.partition(),
      row.offset(),
      row.timestamp()
    };

    return new KettleRow( schema, values );
  }

  @Override
  protected Map<String, Serializable> getFunctionConfig() {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_GETTING_FUNCTION_CONFIG ) );

    Map<String, Serializable> config = ImmutableMap.of(
      SerializableStepMeta.class.getName(), new SerializableStepMeta( stepMeta ),
      MetricsAccumulator.class.getName(), metricsAccumulator );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_FUNCTION_CONFIG_CREATED, config.size() ) );

    return config;
  }

  @Override
  protected void setFunctionConfig( String key, Serializable value ) {
    LOG.logDebug( BaseMessages.getString( PKG, MSG_SETTING_FUNCTION_CONFIG,
                     key, value != null ? value.getClass().getSimpleName() : "null" ) );

    if ( Objects.equals( key, SerializableStepMeta.class.getName() ) ) {
      SerializableStepMeta delegate = (SerializableStepMeta) value;
      stepMeta = delegate.getStepMeta();
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_META_CONFIGURED, stepMeta.getName() ) );
    } else if ( Objects.equals( key, MetricsAccumulator.class.getName() ) ) {
      metricsAccumulator = (MetricsAccumulator) value;
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED2 ) );
    } else {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_IGNORING_UNKNOWN_KEY, key ) );
    }
  }
}
