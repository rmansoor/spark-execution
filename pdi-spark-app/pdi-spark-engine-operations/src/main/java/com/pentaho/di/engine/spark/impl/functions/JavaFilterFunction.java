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
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.SerializableStepMeta;
import org.apache.spark.sql.Row;
import org.codehaus.janino.ExpressionEvaluator;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.javafilter.JavaFilterMeta;

import java.io.Serializable;
import java.util.Map;

public class JavaFilterFunction extends ConfigurableFunction<Row, Boolean> {
  private static final LogChannelInterface LOG = new LogChannel( JavaFilterFunction.class );
  private static final Class<?> PKG = JavaFilterFunction.class;

  // Message keys
  private static final String MSG_INITIALIZING_FUNCTION = "JavaFilterFunction.InitializingFunction";
  private static final String MSG_CONFIGURATION = "JavaFilterFunction.Configuration";
  private static final String MSG_STEP_NAME = "JavaFilterFunction.StepName";
  private static final String MSG_TRUE_PATH_FILTER = "JavaFilterFunction.TruePathFilter";
  private static final String MSG_CONDITION = "JavaFilterFunction.Condition";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED = "JavaFilterFunction.MetricsAccumulatorConfigured";
  private static final String MSG_INITIALIZATION_COMPLETED = "JavaFilterFunction.InitializationCompleted";
  private static final String MSG_CREATING_EVALUATOR = "JavaFilterFunction.CreatingEvaluator";
  private static final String MSG_SETTING_EVALUATOR_PARAMETERS = "JavaFilterFunction.SettingEvaluatorParameters";
  private static final String MSG_PARAMETER_DETAIL = "JavaFilterFunction.ParameterDetail";
  private static final String MSG_EVALUATOR_COOKED = "JavaFilterFunction.EvaluatorCooked";
  private static final String MSG_GETTING_FUNCTION_CONFIG = "JavaFilterFunction.GettingFunctionConfig";
  private static final String MSG_FUNCTION_CONFIG_CREATED = "JavaFilterFunction.FunctionConfigCreated";
  private static final String MSG_SETTING_FUNCTION_CONFIG = "JavaFilterFunction.SettingFunctionConfig";
  private static final String MSG_STEP_META_CONFIGURED = "JavaFilterFunction.StepMetaConfigured";
  private static final String MSG_TRUE_PATH_CONFIGURED = "JavaFilterFunction.TruePathConfigured";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED2 = "JavaFilterFunction.MetricsAccumulatorConfigured2";
  private static final String MSG_IGNORING_UNKNOWN_KEY = "JavaFilterFunction.IgnoringUnknownKey";

  // Serialized Property Keys
  private static final String STEP_META = "JavaFilterFunction-stepMeta";
  private static final String TRUE_PATH = "JavaFilterFunction-truePath";
  private static final String METRICS_ACCUM = "JavaFilterFunction-metricsAccumulator";

  private boolean truePath;
  private transient StepMeta stepMeta;
  private transient MetricsAccumulator metricsAccumulator;
  private transient String condition;
  private transient ExpressionEvaluator evaluator;

  public JavaFilterFunction() {
    super( null );
  }

  public JavaFilterFunction( String operationUuid, StepMeta stepMeta, boolean truePredicate,
                             MetricsAccumulator metricsAccumulator ) {
    super( operationUuid );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZING_FUNCTION,
                  stepMeta.getName(), operationUuid ) );

    this.stepMeta = stepMeta;
    this.truePath = truePredicate;
    this.metricsAccumulator = metricsAccumulator;
    this.condition = MetaHelper.getTypedStepMeta( stepMeta, JavaFilterMeta.class ).getCondition();

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_NAME, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_TRUE_PATH_FILTER, truePredicate ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CONDITION, condition ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED, metricsAccumulator != null ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZATION_COMPLETED, stepMeta.getName() ) );
  }

  @Override
  protected Boolean callFunction( Row row ) throws Exception {

    metricsAccumulator.addRowIn();
    metricsAccumulator.addRowOut();

    // Kettle indicates that creating / cooking the evaluator is an expensive operation; so we will only do this once.
    if ( evaluator == null ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CREATING_EVALUATOR, condition ) );
      long startTime = System.currentTimeMillis();

      evaluator = new ExpressionEvaluator();

      String[] parameterNames = parameterNames( row );
      Class<?>[] parameterTypes = parameterTypes( row );

      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_SETTING_EVALUATOR_PARAMETERS, parameterNames.length ) );
      for ( int i = 0; i < parameterNames.length; i++ ) {
        LOG.logDebug( BaseMessages.getString( PKG, MSG_PARAMETER_DETAIL, i, parameterNames[i], parameterTypes[i].getSimpleName() ) );
      }

      evaluator.setParameters( parameterNames, parameterTypes );
      evaluator.setExpressionType( Boolean.class );
      evaluator.setThrownExceptions( new Class<?>[] { Exception.class } );
      evaluator.cook( condition );

      long elapsedTime = System.currentTimeMillis() - startTime;
      LOG.logDebug( BaseMessages.getString( PKG, MSG_EVALUATOR_COOKED, elapsedTime ) );
    }

    Object[] args = objectArgs( row );
    Boolean formulaResult = (Boolean) evaluator.evaluate( args );

    return truePath == formulaResult;
  }

  private String[] parameterNames( Row row ) {
    return row.schema().fieldNames();
  }

  private Class<?>[] parameterTypes( Row row ) {
    Class<?>[] result = new Class<?>[ row.size() ];
    for ( int i = 0; i < row.size(); i++ ) {
      result[ i ] = row.get( i ).getClass();
    }
    return result;
  }

  private Object[] objectArgs( Row row ) {
    Object[] result = new Object[ row.size() ];
    for ( int i = 0; i < row.size(); i++ ) {
      result[ i ] = row.get( i );
    }
    return result;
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
        condition = MetaHelper.getTypedStepMeta( stepMeta, JavaFilterMeta.class ).getCondition();
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_META_CONFIGURED, stepMeta.getName(), condition ) );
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
