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
import com.pentaho.di.engine.spark.spi.RowUtil;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.SerializableStepMeta;
import org.apache.spark.sql.Row;
import org.pentaho.di.core.Condition;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.filterrows.FilterRowsMeta;

import java.io.Serializable;
import java.util.Map;


public class KettleFilterFunction extends ConfigurableFunction<Row, Boolean> {
  private static final LogChannelInterface LOG = new LogChannel( KettleFilterFunction.class );
  private static final Class<?> PKG = KettleFilterFunction.class;

  // Message keys
  private static final String MSG_INITIALIZING_FUNCTION = "KettleFilterFunction.InitializingFunction";
  private static final String MSG_CONFIGURATION = "KettleFilterFunction.Configuration";
  private static final String MSG_STEP_NAME = "KettleFilterFunction.StepName";
  private static final String MSG_TRUE_PATH_FILTER = "KettleFilterFunction.TruePathFilter";
  private static final String MSG_ROW_META_FIELDS = "KettleFilterFunction.RowMetaFields";
  private static final String MSG_CONDITION_CONFIGURED = "KettleFilterFunction.ConditionConfigured";
  private static final String MSG_CONDITION_DETAIL = "KettleFilterFunction.ConditionDetail";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED = "KettleFilterFunction.MetricsAccumulatorConfigured";
  private static final String MSG_INITIALIZATION_COMPLETED = "KettleFilterFunction.InitializationCompleted";
  private static final String MSG_GETTING_FUNCTION_CONFIG = "KettleFilterFunction.GettingFunctionConfig";
  private static final String MSG_FUNCTION_CONFIG_CREATED = "KettleFilterFunction.FunctionConfigCreated";
  private static final String MSG_SETTING_FUNCTION_CONFIG = "KettleFilterFunction.SettingFunctionConfig";
  private static final String MSG_STEP_META_CONFIGURED = "KettleFilterFunction.StepMetaConfigured";
  private static final String MSG_TRUE_PATH_CONFIGURED = "KettleFilterFunction.TruePathConfigured";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED2 = "KettleFilterFunction.MetricsAccumulatorConfigured2";
  private static final String MSG_IGNORING_UNKNOWN_KEY = "KettleFilterFunction.IgnoringUnknownKey";

  //serialized properties
  private static final String STEP_META = "KettleFilterFunction-stepMeta";
  private static final String TRUE_PATH = "KettleFilterFunction-truePath";
  private static final String METRICS_ACCUM = "KettleFilterFunction-metricsAccumulator";

  private boolean truePath;
  private transient StepMeta stepMeta;
  private transient MetricsAccumulator metricsAccumulator;
  private transient RowMetaInterface rowMetaInterface;
  private transient Condition condition;

  public KettleFilterFunction() {
    super( null );
  }

  public KettleFilterFunction( String operationUuid, StepMeta stepMeta, boolean truePredicate,
                               MetricsAccumulator metricsAccumulator ) {
    super( operationUuid );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZING_FUNCTION,
                  stepMeta.getName(), operationUuid ) );

    this.stepMeta = stepMeta;
    this.truePath = truePredicate;
    this.metricsAccumulator = metricsAccumulator;
    this.rowMetaInterface = MetaHelper.getRowMeta( stepMeta.getParentTransMeta(), stepMeta.getName() );
    this.condition = MetaHelper.getTypedStepMeta( stepMeta, FilterRowsMeta.class ).getCondition();

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_NAME, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_TRUE_PATH_FILTER, truePredicate ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_ROW_META_FIELDS, rowMetaInterface.size() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CONDITION_CONFIGURED, condition != null ) );
    if ( condition != null ) {
      LOG.logDebug( BaseMessages.getString( PKG, MSG_CONDITION_DETAIL, condition.toString() ) );
    }
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED, metricsAccumulator != null ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZATION_COMPLETED, stepMeta.getName() ) );
  }

  @Override
  protected Boolean callFunction( Row row ) throws Exception {

    metricsAccumulator.addRowIn();
    metricsAccumulator.addRowOut();

    return truePath == condition.evaluate( rowMetaInterface, RowUtil.getObjects( row ) );
  }

  @Override
  protected Map<String, Serializable> getFunctionConfig() {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_GETTING_FUNCTION_CONFIG ) );

    Map<String, Serializable> config = ImmutableMap.of(
      STEP_META, new SerializableStepMeta( stepMeta ),
      TRUE_PATH, truePath,
      METRICS_ACCUM, metricsAccumulator );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_FUNCTION_CONFIG_CREATED, config.size() ) );

    return config;
  }

  @Override
  protected void setFunctionConfig( String key, Serializable value ) {
    LOG.logDebug( BaseMessages.getString( PKG, MSG_SETTING_FUNCTION_CONFIG,
                     key, value != null ? value.getClass().getSimpleName() : "null" ) );

    switch ( key ) {
      case STEP_META:
        stepMeta = ( (SerializableStepMeta) value ).getStepMeta();
        rowMetaInterface = MetaHelper.getRowMeta( stepMeta.getParentTransMeta(), stepMeta.getName() );
        condition = MetaHelper.getTypedStepMeta( stepMeta, FilterRowsMeta.class ).getCondition();
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_META_CONFIGURED, stepMeta.getName(), rowMetaInterface.size() ) );
        break;
      case TRUE_PATH:
        truePath = (boolean) value;
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_TRUE_PATH_CONFIGURED, truePath ) );
        break;
      case METRICS_ACCUM:
        metricsAccumulator = (MetricsAccumulator) value;
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED2 ) );
        break;
      default:
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_IGNORING_UNKNOWN_KEY, key ) );
        break;
    }
  }
}
