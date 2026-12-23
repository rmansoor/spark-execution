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
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.api.java.function.Function;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.api.java.function.PairFunction;
import scala.Tuple2;

import java.io.Serializable;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;

/**
 * Instantiates and configures a function stored in the PluginRegistry
 * <p>
 * Created by hudak on 3/23/17.
 */
public final class RegisteredFunction<T, R> implements Function<T, R>, FunctionInfo {
  private static final long serialVersionUID = -8317956561111332369L;

  private final String pluginId;
  private final String className;
  private final ImmutableMap<String, Serializable> config;
  private transient ConfigurableFunction<T, R> function;

  public RegisteredFunction( String pluginId, String className, Map<String, ? extends Serializable> config ) {
    this.pluginId = pluginId;
    this.className = className;
    this.config = ImmutableMap.copyOf( config );
  }

  public RegisteredFunction( String pluginId, ConfigurableFunction<T, R> function ) {
    this( pluginId, function.getClass().getName(), function.getConfig() );
    this.function = function;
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

  public ImmutableMap<String, Serializable> getConfig() {
    return config;
  }

  @Override public R call( T input ) throws Exception {
    FunctionConfigUtil.initialize( this );
    return function.call( input );
  }

  @SuppressWarnings( "unchecked" )
  public <O> FlatMapFunction<T, O> toFlatMap() {
    return t -> (Iterator<O>) RegisteredFunction.this.call( t );
  }

  public <R, S> MapPartitionsFunction<R, S> toMapPartitionsFunction() {
    return t -> (Iterator<S>) RegisteredFunction.this.call( (T) t );
  }

  @SuppressWarnings( "unchecked" )
  public <T1, T2> PairFunction<T, T1, T2> toPair() {
    return t -> (Tuple2<T1, T2>) RegisteredFunction.this.call( t );
  }

  public MapFunction<T, R> toMap() {
    return t -> RegisteredFunction.this.call( t );
  }

  @Override public boolean equals( Object o ) {
    if ( this == o ) {
      return true;
    }
    if ( o == null || getClass() != o.getClass() ) {
      return false;
    }
    RegisteredFunction<?, ?> that = (RegisteredFunction<?, ?>) o;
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
