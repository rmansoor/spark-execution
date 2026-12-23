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

package com.pentaho.di.engine.spark.impl.engine;

import com.pentaho.di.engine.spark.impl.SparkEngine;
import com.pentaho.di.engine.spark.impl.resolvers.PluginRegistryResolver;
import org.pentaho.di.core.annotations.EnginePlugin;
import org.pentaho.di.core.util.ExecutorUtil;

/**
 * PluginRegistryResolverSparkEngine is a concrete implementation of the {@link SparkEngine} for Pentaho.
 * <p>
 * It is registered as an engine plugin with id "spark" and initializes the engine with a default executor
 * and a {@link PluginRegistryResolver} configured with a set of step names that require forced coalescing.
 * </p>
 */
@EnginePlugin( id = "spark", name = "Plugin Registry Resolver Spark Engine" )
public class PluginRegistryResolverSparkEngine extends SparkEngine {

  /**
   * Constructs a new PluginRegistryResolverSparkEngine with default executor and plugin registry resolver.
   * forced coalesce steps are joined into a single pipe-separated string and passed to the PluginRegistryResolver.
   */
  public PluginRegistryResolverSparkEngine() {
    super( ExecutorUtil.getExecutor(), new PluginRegistryResolver() );
  }

  @Override public String getId() {
    return PluginRegistryResolverSparkEngine.class.getAnnotation( EnginePlugin.class ).id();
  }
}
