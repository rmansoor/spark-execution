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
import org.apache.spark.api.java.function.Function;
import org.apache.spark.sql.Row;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.i18n.BaseMessages;

import java.io.Serializable;
import java.util.Iterator;
import java.util.Map;

public class DummyRowFunction extends ConfigurableFunction<Iterator<Row>, Iterator<org.apache.spark.sql.Row>>
  implements Function<Iterator<Row>, Iterator<org.apache.spark.sql.Row>> {
  private static final Class<?> PKG = DummyRowFunction.class;
  private static final LogChannelInterface LOG = new LogChannel( DummyRowFunction.class );

  private static final String MSG_INITIALIZING_FUNCTION = "DummyRowFunction.InitializingFunction";
  private static final String MSG_CONFIGURATION = "DummyRowFunction.Configuration";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED = "DummyRowFunction.MetricsAccumulatorConfigured";
  private static final String MSG_INITIALIZATION_COMPLETED = "DummyRowFunction.InitializationCompleted";
  private static final String MSG_CREATING_FUNCTION_ITERATOR = "DummyRowFunction.CreatingFunctionIterator";
  private static final String MSG_GETTING_FUNCTION_CONFIG = "DummyRowFunction.GettingFunctionConfig";
  private static final String MSG_FUNCTION_CONFIG_CREATED = "DummyRowFunction.FunctionConfigCreated";
  private static final String MSG_SETTING_FUNCTION_CONFIG = "DummyRowFunction.SettingFunctionConfig";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED2 = "DummyRowFunction.MetricsAccumulatorConfigured2";
  private static final String MSG_UNEXPECTED_CONFIG_KEY = "DummyRowFunction.UnexpectedConfigKey";

  static final String METRICS_ACCUM = "DummyRowFunction-metricsAccumulator";
  private static final long serialVersionUID = 1L;
  private transient MetricsAccumulator metricsAccumulator;

  public DummyRowFunction() {
    super( null );
  }

  public DummyRowFunction( String operationUuid, MetricsAccumulator metricsAccumulator ) {
    super( operationUuid );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZING_FUNCTION, operationUuid ) );

    this.metricsAccumulator = metricsAccumulator;

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED, metricsAccumulator != null ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZATION_COMPLETED ) );
  }

  @Override
  protected Iterator<org.apache.spark.sql.Row> callFunction( Iterator<Row> row ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CREATING_FUNCTION_ITERATOR ) );

    return new FunctionIterator<Row>( getOperationUuid() ) {

      @Override
      public boolean hasNext() {
        return row.hasNext();
      }

      @Override
      protected Row nextObject() throws Exception {
        metricsAccumulator.addRowIn();
        metricsAccumulator.addRowOut();
        return row.next();
      }
    };
  }

  @Override
  protected Map<String, Serializable> getFunctionConfig() {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_GETTING_FUNCTION_CONFIG ) );

    Map<String, Serializable> config = ImmutableMap.of( METRICS_ACCUM, metricsAccumulator );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_FUNCTION_CONFIG_CREATED, config.size() ) );

    return config;
  }

  @Override
  protected void setFunctionConfig( String key, Serializable value ) {
    LOG.logDebug( BaseMessages.getString( PKG, MSG_SETTING_FUNCTION_CONFIG,
                     key, value != null ? value.getClass().getSimpleName() : "null" ) );

    if ( METRICS_ACCUM.equals( key ) ) {
      metricsAccumulator = (MetricsAccumulator) value;
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED2 ) );
    } else {
      LOG.logError( BaseMessages.getString( PKG, MSG_UNEXPECTED_CONFIG_KEY, key ) );
    }
  }
}

