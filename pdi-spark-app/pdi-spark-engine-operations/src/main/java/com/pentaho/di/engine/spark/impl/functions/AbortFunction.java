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

import com.google.common.annotations.VisibleForTesting;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.CustomCollectionAccumulator;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.engine.spark.spi.ConfigurableFunction;
import com.pentaho.di.engine.spark.util.SerializableStepMeta;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.sql.Row;
import org.apache.spark.util.AccumulatorV2;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.reporting.LogEntry;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

public class AbortFunction extends ConfigurableFunction<Row, Row> implements MapFunction<Row, Row> {
  private static final LogChannelInterface LOG = new LogChannel( AbortFunction.class );
  private static final Class<?> PKG = AbortFunction.class;

  //serialized properties
  private static final String STEP_META = "AbortFunction-stepMeta";
  private static final String METRICS_ACCUM = "AbortFunction-metricsAccumulator";
  private static final String LOGGER = "AbortFunction-logger";
  private static final String LOG_ROWS = "AbortFunction-logRows";

  private static final String SEPARATOR = ":  ";

  // Message keys for internationalization
  private static final String MSG_INITIALIZING_FUNCTION = "AbortFunction.InitializingFunction";
  private static final String MSG_CONFIGURATION = "AbortFunction.Configuration";
  private static final String MSG_STEP_NAME = "AbortFunction.StepName";
  private static final String MSG_LOG_ROWS_ENABLED = "AbortFunction.LogRowsEnabled";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED = "AbortFunction.MetricsAccumulatorConfigured";
  private static final String MSG_FUNCTION_LOGGER_CONFIGURED = "AbortFunction.FunctionLoggerConfigured";
  private static final String MSG_FUNCTION_LOGGER_EMPTY = "AbortFunction.FunctionLoggerEmpty";
  private static final String MSG_INITIALIZATION_COMPLETED = "AbortFunction.InitializationCompleted";
  private static final String MSG_INITIALIZING_TEST_CONSTRUCTOR = "AbortFunction.InitializingTestConstructor";
  private static final String MSG_TEST_CONFIGURATION = "AbortFunction.TestConfiguration";
  private static final String MSG_FUNCTION_LOGGER_PROVIDED = "AbortFunction.FunctionLoggerProvided";
  private static final String MSG_TEST_INITIALIZATION_COMPLETED = "AbortFunction.TestInitializationCompleted";
  private static final String MSG_PROCESSING_ROW = "AbortFunction.ProcessingRow";
  private static final String MSG_ROW_LOGGED = "AbortFunction.RowLogged";
  private static final String MSG_ROW_PROCESSING_COMPLETED = "AbortFunction.RowProcessingCompleted";
  private static final String MSG_GETTING_FUNCTION_CONFIG = "AbortFunction.GettingFunctionConfig";
  private static final String MSG_FUNCTION_CONFIG_CREATED = "AbortFunction.FunctionConfigCreated";
  private static final String MSG_SETTING_FUNCTION_CONFIG = "AbortFunction.SettingFunctionConfig";
  private static final String MSG_STEP_META_CONFIGURED = "AbortFunction.StepMetaConfigured";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED2 = "AbortFunction.MetricsAccumulatorConfigured2";
  private static final String MSG_FUNCTION_LOGGER_CONFIGURED2 = "AbortFunction.FunctionLoggerConfigured2";
  private static final String MSG_LOG_ROWS_SETTING_CONFIGURED = "AbortFunction.LogRowsSettingConfigured";
  private static final String MSG_UNEXPECTED_CONFIG_KEY = "AbortFunction.UnexpectedConfigKey";

  private transient FunctionLogger functionLogger;
  private transient StepMeta stepMeta;
  private transient MetricsAccumulator metricsAccumulator;
  private transient boolean logRows;

  public AbortFunction() {
    super( null );
  }

  @SuppressWarnings( "unchecked" )
  public AbortFunction( String operationUuid, StepMeta stepMeta, Subscriber subscriber,
                        boolean logRows ) {
    super( operationUuid );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZING_FUNCTION,
                  stepMeta.getName(), operationUuid ) );

    this.stepMeta = stepMeta;
    this.logRows = logRows;
    metricsAccumulator = subscriber.getMetricsAccumulator();

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_NAME, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_LOG_ROWS_ENABLED, logRows ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED, metricsAccumulator != null ) );

    AccumulatorV2 accum = subscriber.getAccumulators().get( SparkEngineContext.OP_LOGGING_ACCUM );
    if ( accum instanceof CustomCollectionAccumulator ) {
      functionLogger = new FunctionLogger( (CustomCollectionAccumulator<LogEntry>) accum );
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_FUNCTION_LOGGER_CONFIGURED ) );
    } else {
      functionLogger = FunctionLogger.EMPTY;
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_FUNCTION_LOGGER_EMPTY ) );
    }

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZATION_COMPLETED, stepMeta.getName() ) );
  }

  @VisibleForTesting AbortFunction( String operationUuid, StepMeta stepMeta, Subscriber subscriber,
                                    boolean logRows, FunctionLogger functionLogger ) {
    super( operationUuid );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZING_TEST_CONSTRUCTOR,
                  stepMeta.getName(), operationUuid ) );

    this.stepMeta = stepMeta;
    this.logRows = logRows;
    metricsAccumulator = subscriber.getMetricsAccumulator();
    this.functionLogger = functionLogger;

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_TEST_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_NAME, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_LOG_ROWS_ENABLED, logRows ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_FUNCTION_LOGGER_PROVIDED, functionLogger != null ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_TEST_INITIALIZATION_COMPLETED ) );
  }

  @Override
  protected Row callFunction( Row row ) throws Exception {
    LOG.logDebug( BaseMessages.getString( PKG, MSG_PROCESSING_ROW, stepMeta.getName() ) );

    metricsAccumulator.addRowIn();

    if ( logRows ) {
      String rowLog = stepMeta.getName() + SEPARATOR + row.toString();
      functionLogger.basic( rowLog );
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_ROW_LOGGED, rowLog ) );
    }

    metricsAccumulator.addRowOut();

    LOG.logDebug( BaseMessages.getString( PKG, MSG_ROW_PROCESSING_COMPLETED, stepMeta.getName() ) );

    return row;
  }

  @Override
  protected Map<String, Serializable> getFunctionConfig() {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_GETTING_FUNCTION_CONFIG ) );

    Map<String, Serializable> map = new HashMap<>();
    map.put( STEP_META, new SerializableStepMeta( stepMeta ) );
    map.put( METRICS_ACCUM, metricsAccumulator );
    map.put( LOGGER, functionLogger );
    map.put( LOG_ROWS, logRows );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_FUNCTION_CONFIG_CREATED, map.size() ) );

    return map;
  }

  @Override
  protected void setFunctionConfig( String key, Serializable value ) {
    LOG.logDebug( BaseMessages.getString( PKG, MSG_SETTING_FUNCTION_CONFIG,
                     key, value != null ? value.getClass().getSimpleName() : "null" ) );

    switch ( key ) {
      case STEP_META:
        stepMeta = ( (SerializableStepMeta) value ).getStepMeta();
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_META_CONFIGURED, stepMeta.getName() ) );
        break;
      case METRICS_ACCUM:
        metricsAccumulator = (MetricsAccumulator) value;
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED2 ) );
        break;
      case LOGGER:
        functionLogger = (FunctionLogger) value;
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_FUNCTION_LOGGER_CONFIGURED2 ) );
        break;
      case LOG_ROWS:
        logRows = (boolean) value;
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_LOG_ROWS_SETTING_CONFIGURED, logRows ) );
        break;
      default:
        LOG.logError( BaseMessages.getString( PKG, MSG_UNEXPECTED_CONFIG_KEY, key ) );
        throw new IllegalStateException( "Unexpected value: " + key );
    }
  }
}
