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

package com.pentaho.di.engine.spark.util;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.pentaho.di.engine.spark.SystemManager;
import com.pentaho.di.engine.spark.api.SparkOperationFactoryPluginRegistry;
import com.pentaho.di.engine.spark.spi.ConfigurableFunction;
import com.pentaho.di.engine.spark.spi.FunctionInfo;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;

public class FunctionConfigUtil {
  private static final Logger LOG = LoggerFactory.getLogger( FunctionConfigUtil.class );
  @VisibleForTesting public static SystemManager systemManager = SystemManager.getInstance();

  private FunctionConfigUtil() {
  }

  public static void initialize( FunctionInfo registeredFunction ) throws KettlePluginException {
    ConfigurableFunction function = registeredFunction.getFunction();
    if ( function == null ) {
      systemManager.initializeOnce();
      String functionString = registeredFunction.toString();
      LOG.debug( functionString );

      String pluginId = registeredFunction.getPluginId();

      String className = registeredFunction.getClassName();
      try {
        // Load operation factory from newly created PluginSparkOperationFactoryPluginRegistry
        SparkOperationFactoryPluginRegistry pluginRegistry = systemManager.getOperationFactoryPluginRegistry();
        function = pluginRegistry.getOperationFactoryByStepId( pluginId )
          .getFunction( className );
      } catch ( Exception e ) {
        throw new KettlePluginException( pluginId + " not found", e );
      }

      LogChannelInterface functionLogChannel = function.getLogChannel();
      functionLogChannel.logDebug( "Function class " + function.getClass().getName() );
      functionLogChannel.logDetailed(
        String.format( "Loaded function class %s from pluginID %s", className, pluginId ) );

      ImmutableMap<String, Serializable> config = registeredFunction.getConfig();
      functionLogChannel.logDetailed( "Configuring with " + config.keySet() );
      function.setConfig( config );
    }
    registeredFunction.setFunction( function );
  }
}
