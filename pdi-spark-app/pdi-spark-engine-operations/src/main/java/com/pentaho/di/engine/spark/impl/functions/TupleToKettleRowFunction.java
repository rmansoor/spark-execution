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
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.sql.Row;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.streaming.common.BaseStreamStepMeta;
import scala.Tuple2;

import java.io.Serializable;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;

public class TupleToKettleRowFunction extends ConfigurableFunction<Iterator<Tuple2<String, Object>>, Iterator<Row>>
  implements FlatMapFunction<Iterator<Tuple2<String, Object>>, Row> {
  private static final LogChannelInterface LOG = new LogChannel( TupleToKettleRowFunction.class );
  private static final Class<?> PKG = TupleToKettleRowFunction.class;
  private static final long serialVersionUID = -6483887919649893073L;

  // Message keys for internationalization
  private static final String MSG_INITIALIZING_FUNCTION = "TupleToKettleRowFunction.InitializingFunction";
  private static final String MSG_CONFIGURATION = "TupleToKettleRowFunction.Configuration";
  private static final String MSG_STEP_NAME = "TupleToKettleRowFunction.StepName";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED = "TupleToKettleRowFunction.MetricsAccumulatorConfigured";
  private static final String MSG_INITIALIZATION_COMPLETED = "TupleToKettleRowFunction.InitializationCompleted";
  private static final String MSG_INITIALIZING_CONVERSION = "TupleToKettleRowFunction.InitializingConversion";
  private static final String MSG_ROW_META_CREATED = "TupleToKettleRowFunction.RowMetaCreated";
  private static final String MSG_ROW_META_FIELD_NAMES = "TupleToKettleRowFunction.RowMetaFieldNames";
  private static final String MSG_CREATING_ITERATOR = "TupleToKettleRowFunction.CreatingIterator";
  private static final String MSG_CONVERTING_TUPLE = "TupleToKettleRowFunction.ConvertingTuple";
  private static final String MSG_CREATING_KETTLE_ROW = "TupleToKettleRowFunction.CreatingKettleRow";
  private static final String MSG_GETTING_FUNCTION_CONFIG = "TupleToKettleRowFunction.GettingFunctionConfig";
  private static final String MSG_FUNCTION_CONFIG_CREATED = "TupleToKettleRowFunction.FunctionConfigCreated";
  private static final String MSG_SETTING_FUNCTION_CONFIG = "TupleToKettleRowFunction.SettingFunctionConfig";
  private static final String MSG_STEP_META_CONFIGURED = "TupleToKettleRowFunction.StepMetaConfigured";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED_SET = "TupleToKettleRowFunction.MetricsAccumulatorConfiguredSet";
  private static final String MSG_IGNORING_UNKNOWN_KEY = "TupleToKettleRowFunction.IgnoringUnknownKey";

  private transient StepMeta stepMeta;
  private MetricsAccumulator metricsAccumulator;

  public TupleToKettleRowFunction() {
    super( null );
  }

  public TupleToKettleRowFunction( String operationUuid, StepMeta stepMeta, MetricsAccumulator metricsAccumulator ) {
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
  protected Iterator<Row> callFunction( Iterator<Tuple2<String, Object>> messageIterator ) throws Exception {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INITIALIZING_CONVERSION ) );

    RowMetaInterface rowMeta = ( (BaseStreamStepMeta) stepMeta.getStepMetaInterface() )
      .getRowMeta( stepMeta.getName(), stepMeta.getParentTransMeta() );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_ROW_META_CREATED, rowMeta.size() ) );
    LOG.logDebug( BaseMessages.getString( PKG, MSG_ROW_META_FIELD_NAMES, String.join( ", ", rowMeta.getFieldNames() ) ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_CREATING_ITERATOR ) );

    return new FunctionIterator<Row>( getOperationUuid() ) {

      @Override
      public boolean hasNext() {
        return messageIterator.hasNext();
      }

      @Override
      protected Row nextObject() throws Exception {

        metricsAccumulator.addRowIn();
        Tuple2<String, Object> message = messageIterator.next();

        if ( LOG.isRowLevel() ) {
          LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CONVERTING_TUPLE,
                          message._1(), message._2() != null ? message._2().getClass().getSimpleName() : "null" ) );
        }

        return toKettleRow( message, rowMeta );
      }
    };
  }

  private Row toKettleRow( Tuple2<String, Object> message, RowMetaInterface rowMeta ) {
    if ( LOG.isRowLevel() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CREATING_KETTLE_ROW,
                       message._1(), message._2() != null ) );
    }

    Object[] values = new Object[] {
      message._2(), //data
      message._1() //topic
    };

    return new KettleRow( rowMeta, values );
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
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED_SET ) );
    } else {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_IGNORING_UNKNOWN_KEY, key ) );
    }
  }
}
