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

package com.pentaho.di.engine.spark.impl.resolvers;

import com.google.common.annotations.VisibleForTesting;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.SparkOperationFactoryPluginRegistry;
import com.pentaho.di.engine.spark.api.SparkOperationResolver;
import com.pentaho.di.engine.spark.impl.ops.GenericSparkOperation;
import com.pentaho.di.engine.spark.plugintype.SparkOperationMappingPluginType;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.SparkStepsCategory;
import com.pentaho.di.engine.spark.util.SparkTuningInjector;
import com.pentaho.di.engine.spark.util.Util;
import com.pentaho.di.engine.spark.util.WebsocketLogger;
import com.pentaho.di.engine.spark.util.WebsocketLoggerInterface;
import org.apache.commons.lang3.StringUtils;
import org.apache.spark.api.java.JavaSparkContext;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.core.logging.KettleLogStore;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

public class PluginRegistryResolver implements SparkOperationResolver {

  private static final Class<?> PKG = PluginRegistryResolver.class;

  //messages
  private static final String SLCT_STEP_RUN_AS_SPARK_NATIVE = "PluginRegistryResolver.SelectStepRunAsSparkNative";
  private static final String SLCT_STEP_RUN_IN_PARALLEL = "PluginRegistryResolver.SelectStepRunInParallel";
  private static final String IN_PARALLEL = "PluginRegistryResolver.InParallel";
  private static final String SPARK_OPERATION_FACTORY_LOAD_ERROR =
    "PluginRegistryResolver.SparkOperationFactoryLoadError";

  private final LogChannelInterface logChannel;
  private final SparkOperationFactoryPluginRegistry sparkOperationFactoryPluginRegistry;

  private final WebsocketLoggerInterface websocketLogger;

  private final AtomicBoolean displayedForcedCoalesceWarning = new AtomicBoolean( false );

  public PluginRegistryResolver() {
    this( SparkOperationMappingPluginType.getInstance(),
      KettleLogStore.getLogChannelInterfaceFactory()::create, new WebsocketLogger() );
  }

  @VisibleForTesting
  public PluginRegistryResolver( SparkOperationFactoryPluginRegistry sparkOperationFactoryPluginRegistry,
                                 Function<Object, LogChannelInterface> logChannelFunction,
                                 WebsocketLoggerInterface websocketLogger ) {
    logChannel = logChannelFunction.apply( this );
    this.sparkOperationFactoryPluginRegistry = sparkOperationFactoryPluginRegistry;
    this.websocketLogger = websocketLogger;
  }

  @Override public SparkOperation resolve( Operation operation, Transformation transformation, StepMeta stepMeta,
                                           JavaSparkContext sparkContext, ExecutionContext executionContext )
    throws KettlePluginException {
    SparkOperationFactory sparkOperationFactory = null;

    logChannel.setLogLevel( Util.mapKettleLogLevel( executionContext.getLoggingLogLevel() ) );

    try {
      String stepId = stepMeta.getTypeId();
      sparkOperationFactory = sparkOperationFactoryPluginRegistry.getOperationFactoryByStepId( stepId );
    } catch ( KettlePluginException e ) {
      logChannel.logError(
        BaseMessages.getString( PKG, SPARK_OPERATION_FACTORY_LOAD_ERROR ) + stepMeta.getTypeId(), e );
      throw e;
    }

    if ( sparkOperationFactory != null && !sparkOperationFactory.supports( stepMeta ) ) {
      logChannel.logBasic( "Step " + stepMeta.getName() + " uses options the native Spark operation does not support;"
        + " it runs as a generic Kettle step" );
      sparkOperationFactory = null;
    }

    SparkOperation sparkOperation;
    if ( sparkOperationFactory != null ) {
      //Throw error if constructor logic fails
      try {
        sparkOperation =
          sparkOperationFactory.getOperation( operation, transformation, stepMeta, sparkContext, executionContext );
        logChannel.logDebug( BaseMessages.getString( PKG, SLCT_STEP_RUN_AS_SPARK_NATIVE, stepMeta.getStepID(),
          sparkOperation.getClass().getSimpleName() ) );
      } catch ( Exception ex ) {
        throw new KettlePluginException( "Error constructing Spark Operation " + stepMeta.getName() );
      }
    } else {
      boolean isParallelSafe = SparkStepsCategory.isParallelSafe( stepMeta.getStepID() );

      // Warn the user of forced coalescence, non-parallel execution
      if ( !isParallelSafe && !displayedForcedCoalesceWarning.get() ) {
        String warningMessage =
          BaseMessages.getString( this.getClass(), "PluginRegistryResolver.ForcingCoalesceWarning" );
        logChannel.logBasic( warningMessage ); //daemon log
        websocketLogger.basic( warningMessage ); //PDI log
        displayedForcedCoalesceWarning.set( true );
      }

      sparkOperation = new GenericSparkOperation( sparkContext, operation, stepMeta, isParallelSafe );
      logChannel.logDebug( BaseMessages
        .getString( PKG, SLCT_STEP_RUN_IN_PARALLEL, stepMeta.getStepID(),
          ( isParallelSafe ? BaseMessages.getString( PKG, IN_PARALLEL ) : StringUtils.EMPTY ),
          sparkOperation.getClass().getSimpleName() ) );
    }

    try {
      SparkTuningInjector injector = new SparkTuningInjector( sparkOperation, stepMeta );
      return injector.injectTuningSettings();
    } catch ( RuntimeException ex ) {
      logChannel.logBasic( String.format( "Error applying tuning settings: %s", ex.getMessage() ) );
      //TODO: figure out if we die here
    }

    return sparkOperation;
  }
}
