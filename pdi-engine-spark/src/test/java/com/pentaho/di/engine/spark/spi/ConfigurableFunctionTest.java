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

import com.google.common.collect.ImmutableSet;
import com.pentaho.di.engine.spark.api.SparkMapFunctionException;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.Iterator;
import java.util.Map;
import java.util.UUID;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class ConfigurableFunctionTest {
  private static final String OPERATION_UUID = UUID.randomUUID().toString();
  private static final String EXCEPTION_MESSAGE = "Something happened";

  private ConfigurableUUIDGenerator function;

  @Before
  public void setUp() throws Exception {
    function = new ConfigurableUUIDGenerator( OPERATION_UUID );

    assertEquals( 10, ImmutableSet.copyOf( function.call( 10 ) ).size() );
  }

  @Test
  public void serialization() throws Exception {
    ByteArrayOutputStream outputBuffer = new ByteArrayOutputStream();
    ObjectOutputStream outputStream = new ObjectOutputStream( outputBuffer );
    outputStream.writeObject( function );

    ObjectInputStream inputStream = new ObjectInputStream( new ByteArrayInputStream( outputBuffer.toByteArray() ) );
    ConfigurableUUIDGenerator readFunction = (ConfigurableUUIDGenerator) inputStream.readObject();

    assertEquals( function, readFunction );
    assertEquals( 20, ImmutableSet.copyOf( readFunction.call( 20 ) ).size() );
  }

  @Test
  public void asRegisteredFunction() throws Exception {
    final String pluginId = "plugin";
    RegisteredFunction<Integer, Iterator<UUID>> registeredFunction = function.asRegisteredFunction( pluginId );

    assertEquals( pluginId, registeredFunction.getPluginId() );
    assertEquals( ConfigurableUUIDGenerator.class.getName(), registeredFunction.getClassName() );
    assertEquals( function.getConfig(), registeredFunction.getConfig() );

    // If created locally, no need to load it from the plugin registry
    assertEquals( 20, ImmutableSet.copyOf( registeredFunction.call( 20 ) ).size() );
  }

  @Test
  public void handleException() {
    ConfigurableFunction<Object, Object> configurableFunction =
      new ConfigurableFunction<Object, Object>( OPERATION_UUID ) {
        @Override protected Object callFunction( Object row ) throws Exception {
          throw new Exception( EXCEPTION_MESSAGE );
        }

        @Override protected void setFunctionConfig( String key, Serializable value ) {
        }

        @Override protected Map<String, Serializable> getFunctionConfig() {
          return null;
        }
      };

    try {
      configurableFunction.call( null );
      fail( "Exception should of been thrown" );
    } catch ( SparkMapFunctionException e ) {
      assertEquals( OPERATION_UUID, e.getUuid() );
      Throwable cause = e.getCause();
      assertTrue( cause instanceof Exception );
      assertEquals( EXCEPTION_MESSAGE, cause.getMessage() );
    }
  }
}
