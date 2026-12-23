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

package com.pentaho.di.engine.spark.spi;

import com.google.common.collect.ImmutableMap;
import com.pentaho.di.engine.spark.util.FunctionConfigUtil;
import org.apache.spark.api.java.function.MapPartitionsFunction;

import java.io.Serializable;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;

public class RegisteredMapPartitionsFunction<T, R> implements MapPartitionsFunction<T, R>, FunctionInfo {
  private static final long serialVersionUID = -5636090272695031929L;

  private final String pluginId;
  private final String className;
  private final ImmutableMap<String, Serializable> config;
  private transient ConfigurableFunction<Iterator<T>, Iterator<R>> function;

  public RegisteredMapPartitionsFunction( String pluginId, String className,
                                          Map<String, ? extends Serializable> config ) {
    this.pluginId = pluginId;
    this.className = className;
    this.config = ImmutableMap.copyOf( config );
  }

  public RegisteredMapPartitionsFunction( String pluginId, ConfigurableFunction<Iterator<T>, Iterator<R>> function ) {
    this( pluginId, function.getClass().getName(), function.getConfig() );
    this.function = function;
  }

  @Override public Iterator<R> call( Iterator<T> input ) throws Exception {
    FunctionConfigUtil.initialize( this );
    return function.call( input );
  }

  public String getPluginId() {
    return pluginId;
  }

  public String getClassName() {
    return className;
  }

  @Override public ConfigurableFunction getFunction() {
    return function;
  }

  @Override public void setFunction( ConfigurableFunction function ) {
    this.function = function;
  }

  public ImmutableMap getConfig() {
    return config;
  }

  @Override public boolean equals( Object o ) {
    if ( this == o ) {
      return true;
    }
    if ( o == null || getClass() != o.getClass() ) {
      return false;
    }
    RegisteredMapPartitionsFunction<?, ?> that = (RegisteredMapPartitionsFunction<?, ?>) o;
    return Objects.equals( pluginId, that.pluginId )
      && Objects.equals( className, that.className )
      && Objects.equals( config, that.config );
  }

  @Override public int hashCode() {
    return Objects.hash( pluginId, className, config );
  }

  @Override public String toString() {
    return "RegisteredFunction{"
      + "pluginId='" + pluginId + '\''
      + ", className='" + className
      + ", config=" + '\'' + config
      + ", function=" + function + '}';
  }
}
