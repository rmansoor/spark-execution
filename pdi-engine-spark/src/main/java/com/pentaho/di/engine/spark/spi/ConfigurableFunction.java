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
import com.pentaho.di.engine.spark.api.SparkMapFunctionException;
import org.apache.spark.api.java.function.Function;
import org.pentaho.di.core.logging.KettleLogStore;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.logging.LogChannelInterfaceFactory;
import org.pentaho.di.engine.api.HasConfig;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Spark function that may be registered with a SparkOperation. Due to the extensible nature of kettle, functions used
 * in RDD method calls must be registered and wrapped with a special generic handler ({@link
 * #asRegisteredFunction(String)}).
 * <p>
 * Implementations must be static and serializable.
 * <p>
 * Created by hudak on 3/21/17.
 */
public abstract class ConfigurableFunction<T, R> implements Function<T, R>, HasConfig {
  private static final long serialVersionUID = 2377705268993509667L;
  private static final String OPERATION_UUID = "OPERATION_UUID";

  static LogChannelInterfaceFactory logChannelFactory = KettleLogStore.getLogChannelInterfaceFactory();
  private transient AtomicReference<LogChannelInterface> logChannelRef = new AtomicReference<>();
  private transient String operationUuid;

  public ConfigurableFunction( String operationUuid ) {
    this.operationUuid = operationUuid;
  }

  public LogChannelInterface getLogChannel() {
    return logChannelRef.updateAndGet( logChannel ->
      Optional.ofNullable( logChannel ).orElseGet( () -> logChannelFactory.create( getClass() ) )
    );
  }

  /**
   * Create a safe version of this function that can be retrieved from the plugin registry. The function class must have
   * been added to the SparkOperationFactory.
   * <p>
   * This method takes a configuration snapshot to be restored. Changes to configuration after this call will not affect
   * the registered function.
   * <p>
   * This should be used whenever injecting a plugin-defined function into the RDD chain. It is not necessary if the
   * function is declared in spark-engine
   *
   * @param pluginId Plugin where this function class is defined. Must be registered with {@link SparkOperationFactory}
   * @return
   */
  public final RegisteredFunction<T, R> asRegisteredFunction( String pluginId ) {
    return new RegisteredFunction<>( pluginId, this );
  }

  public final <S, O> RegisteredMapPartitionsFunction<S, O> asMapPartitionsFunction( String pluginId ) {
    return new RegisteredMapPartitionsFunction( pluginId, this );
  }

  public final <R> RegisteredFilterFunction<R> asFilterFunction( String pluginId ) {
    return new RegisteredFilterFunction( pluginId, this );
  }

  /**
   * Serialize configuration on write-out.
   * <p>
   * Overwrite with caution! Use config where possible to relay fields.
   *
   * @param oos output stream
   */
  private void writeObject( ObjectOutputStream oos ) throws IOException {
    oos.defaultWriteObject();
    oos.writeObject( ImmutableMap.copyOf( getConfig() ) );
  }

  /**
   * Deserialize configuration on read.
   *
   * @param ois input stream
   */
  @SuppressWarnings( "unchecked" )
  private void readObject( ObjectInputStream ois ) throws ClassNotFoundException, IOException {
    ois.defaultReadObject();
    setConfig( (ImmutableMap<String, Serializable>) ois.readObject() );
  }

  /**
   * Specified work that will be done on the next element.
   *
   * @param row Element to do work on
   * @return Output of work done on the input element
   */
  protected abstract R callFunction( T row ) throws Exception;

  /**
   * Overriding the call method so that any exceptions can be wrapped with a
   * {@link SparkMapFunctionException} which can be mapped back to a specific
   * operation.
   *
   * @param row {@link java.util.Iterator#next()}
   * @return {@link java.util.Iterator#next()}
   */
  @Override
  public R call( T row ) {
    try {
      return callFunction( row );
    } catch ( Exception e ) {
      throw new SparkMapFunctionException( operationUuid, "Spark function failed - " + operationUuid, e );
    }
  }

  public String getOperationUuid() {
    return operationUuid;
  }

  protected abstract void setFunctionConfig( String key, Serializable value );

  protected abstract Map<String, Serializable> getFunctionConfig();

  public void setConfig( String key, Serializable value ) {
    if ( OPERATION_UUID.equals( key ) && null != value ) {
      operationUuid = value.toString();
    } else {
      setFunctionConfig( key, value );
    }
  }

  public Map<String, Serializable> getConfig() {
    Optional<Map<String, Serializable>> functionConfig = Optional.ofNullable( getFunctionConfig() );
    ImmutableMap.Builder<String, Serializable> configBuilder = ImmutableMap.builder();
    functionConfig.ifPresent( configBuilder::putAll );

    if ( null != operationUuid ) {
      configBuilder.put( OPERATION_UUID, operationUuid );
    }

    return configBuilder.build();
  }
}
