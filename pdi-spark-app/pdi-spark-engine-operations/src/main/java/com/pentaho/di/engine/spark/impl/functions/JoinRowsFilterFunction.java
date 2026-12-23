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
import org.pentaho.di.trans.steps.joinrows.JoinRowsMeta;

import java.io.Serializable;
import java.util.Map;


public class JoinRowsFilterFunction extends ConfigurableFunction<Row, Boolean> {
  private static final LogChannelInterface LOG = new LogChannel( JoinRowsFilterFunction.class );
  private static final Class<?> PKG = JoinRowsFilterFunction.class;

  // Message keys
  private static final String MSG_INITIALIZING_FUNCTION = "JoinRowsFilterFunction.InitializingFunction";
  private static final String MSG_CONFIGURATION = "JoinRowsFilterFunction.Configuration";
  private static final String MSG_STEP_NAME = "JoinRowsFilterFunction.StepName";
  private static final String MSG_ROW_META_FIELDS = "JoinRowsFilterFunction.RowMetaFields";
  private static final String MSG_CONDITION_CONFIGURED = "JoinRowsFilterFunction.ConditionConfigured";
  private static final String MSG_CONDITION_DETAIL = "JoinRowsFilterFunction.ConditionDetail";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED = "JoinRowsFilterFunction.MetricsAccumulatorConfigured";
  private static final String MSG_INITIALIZATION_COMPLETED = "JoinRowsFilterFunction.InitializationCompleted";
  private static final String MSG_GETTING_FUNCTION_CONFIG = "JoinRowsFilterFunction.GettingFunctionConfig";
  private static final String MSG_FUNCTION_CONFIG_CREATED = "JoinRowsFilterFunction.FunctionConfigCreated";
  private static final String MSG_SETTING_FUNCTION_CONFIG = "JoinRowsFilterFunction.SettingFunctionConfig";
  private static final String MSG_STEP_META_CONFIGURED = "JoinRowsFilterFunction.StepMetaConfigured";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED2 = "JoinRowsFilterFunction.MetricsAccumulatorConfigured2";
  private static final String MSG_IGNORING_UNKNOWN_KEY = "JoinRowsFilterFunction.IgnoringUnknownKey";

  //serialized properties
  private static final String STEP_META = "JoinRowsFilterFunction-stepMeta";
  private static final String METRICS_ACCUM = "JoinRowsFilterFunction-metricsAccumulator";

  private transient StepMeta stepMeta;
  private transient MetricsAccumulator metricsAccumulator;
  private transient RowMetaInterface rowMetaInterface;
  private transient Condition condition;

  public JoinRowsFilterFunction() {
    super( null );
  }

  public JoinRowsFilterFunction( String operationUuid, StepMeta stepMeta, MetricsAccumulator metricsAccumulator ) {
    super( operationUuid );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZING_FUNCTION,
                  stepMeta.getName(), operationUuid ) );

    this.stepMeta = stepMeta;
    this.metricsAccumulator = metricsAccumulator;
    this.rowMetaInterface = MetaHelper.getRowMeta( stepMeta.getParentTransMeta(), stepMeta.getName() );
    this.condition = MetaHelper.getTypedStepMeta( stepMeta, JoinRowsMeta.class ).getCondition();

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_NAME, stepMeta.getName() ) );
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

    return condition.evaluate( rowMetaInterface, RowUtil.getObjects( row ) );
  }

  @Override
  protected Map<String, Serializable> getFunctionConfig() {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_GETTING_FUNCTION_CONFIG ) );

    Map<String, Serializable> config = ImmutableMap.of(
      STEP_META, new SerializableStepMeta( stepMeta ),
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
        condition = MetaHelper.getTypedStepMeta( stepMeta, JoinRowsMeta.class ).getCondition();
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_META_CONFIGURED, stepMeta.getName(), rowMetaInterface.size() ) );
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
