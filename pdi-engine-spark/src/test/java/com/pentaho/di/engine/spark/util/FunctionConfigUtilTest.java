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

import com.google.common.collect.ImmutableMap;
import com.pentaho.di.engine.spark.SystemManager;
import com.pentaho.di.engine.spark.api.SparkOperationFactoryPluginRegistry;
import com.pentaho.di.engine.spark.spi.ConfigurableFunction;
import com.pentaho.di.engine.spark.spi.ConfigurableUUIDGenerator;
import com.pentaho.di.engine.spark.spi.FunctionInfo;
import com.pentaho.di.engine.spark.spi.MapPartitionsUUIDGenerator;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.core.logging.LogChannelInterface;

import java.io.Serializable;
import java.util.UUID;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class FunctionConfigUtilTest {
  private static final String PLUGIN_ID = "Plugin_ID";
  private static final String FUNCTION_CLASS_NAME = ConfigurableUUIDGenerator.class.getName();
  private static final String INSTANCE = "instance";
  private static final UUID UUID_INSTANCE = UUID.randomUUID();
  private static SparkOperationFactoryPluginRegistry pluginRegistry;

  private SparkOperationFactory opFactory;

  @Mock private LogChannelInterface logChannel;

  private static SparkOperationFactory mockSparkOpFactory() throws KettlePluginException {
    FunctionConfigUtil.systemManager = mock( SystemManager.class );
    pluginRegistry = mock( SparkOperationFactoryPluginRegistry.class );
    SparkOperationFactory sparkOperationFactory = mock( SparkOperationFactory.class );

    when( FunctionConfigUtil.systemManager.getOperationFactoryPluginRegistry() ).thenReturn( pluginRegistry );
    when( pluginRegistry.getOperationFactoryByStepId( PLUGIN_ID ) ).thenReturn( sparkOperationFactory );
    return sparkOperationFactory;
  }

  @Before
  public void setUp() throws Exception {
    opFactory = mockSparkOpFactory();
    MapPartitionsUUIDGenerator configurableUUIDGenerator = new MapPartitionsUUIDGenerator();
    configurableUUIDGenerator.setLogChannel( logChannel );
    when( opFactory.getFunction( FUNCTION_CLASS_NAME ) ).thenReturn( (ConfigurableFunction) configurableUUIDGenerator );
  }

  @Test
  public void initializeFunction() throws Exception {
    TestRegisteredFunction registeredFunction = new TestRegisteredFunction();
    registeredFunction.pluginId = PLUGIN_ID;
    registeredFunction.className = FUNCTION_CLASS_NAME;

    assertNull( registeredFunction.getFunction() );
    FunctionConfigUtil.initialize( registeredFunction );

    verify( opFactory ).getFunction( FUNCTION_CLASS_NAME );
    assertNotNull( registeredFunction.getFunction() );
    assertEquals( registeredFunction.getConfig(), registeredFunction.getFunction().getConfig() );

    // Verify the function only needs to be initialized once
    FunctionConfigUtil.initialize( registeredFunction );
    verify( pluginRegistry, times( 1 ) ).getOperationFactoryByStepId( any() );
  }

  @Test
  public void pluginNotFound() throws Exception {
    when( pluginRegistry.getOperationFactoryByStepId( PLUGIN_ID ) ).thenReturn( null );
    TestRegisteredFunction testRegisteredFunction = new TestRegisteredFunction();
    testRegisteredFunction.pluginId = PLUGIN_ID;

    try {
      FunctionConfigUtil.initialize( testRegisteredFunction );
    } catch ( KettlePluginException e ) {
      assertThat( e.getMessage(), containsString( PLUGIN_ID ) );
    }
  }

  @Test
  public void noInitializationNeeded() throws KettlePluginException {
    ConfigurableFunction configurableFunction = new ConfigurableUUIDGenerator();
    FunctionInfo registeredFunction = new TestRegisteredFunction();
    registeredFunction.setFunction( configurableFunction );

    FunctionConfigUtil.initialize( registeredFunction );
    assertEquals( registeredFunction.getFunction(), configurableFunction );
  }

  private class TestRegisteredFunction implements FunctionInfo {
    ConfigurableFunction function;
    String pluginId;
    String className;

    @Override
    public ConfigurableFunction getFunction() {
      return function;
    }

    @Override
    public void setFunction( ConfigurableFunction function ) {
      this.function = function;
    }

    @Override
    public ImmutableMap<String, Serializable> getConfig() {
      return ImmutableMap.of( INSTANCE, UUID_INSTANCE );
    }

    @Override
    public String getPluginId() {
      return pluginId;
    }

    @Override
    public String getClassName() {
      return className;
    }
  }
}
