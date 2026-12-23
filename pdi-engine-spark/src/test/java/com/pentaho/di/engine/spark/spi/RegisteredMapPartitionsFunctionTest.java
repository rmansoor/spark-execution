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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.logging.LogChannelInterface;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.Objects;
import java.util.UUID;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;

@RunWith( MockitoJUnitRunner.class )
public class RegisteredMapPartitionsFunctionTest {
  public static final String PLUGIN_ID = "Plugin_ID";
  public static final String FUNCTION_CLASS_NAME = MapPartitionsUUIDGenerator.class.getName();
  private RegisteredMapPartitionsFunction<Integer, UUID> registeredFunction;
  @Mock private LogChannelInterface logChannel;
  private MapPartitionsUUIDGenerator configurableFunction;

  @Before
  public void setUp() throws Exception {
    configurableFunction = new MapPartitionsUUIDGenerator();
    configurableFunction.setLogChannel( logChannel );

    registeredFunction =
      new RegisteredMapPartitionsFunction<>( PLUGIN_ID, configurableFunction );
  }

  @Test
  public void callFunction() throws Exception {
    assertThat( ImmutableList.copyOf( registeredFunction.call( ImmutableList.of( 10, 20, 30 ).iterator() ) ),
      hasSize( 3 ) );
    assertThat( ImmutableList.copyOf( registeredFunction.call( ImmutableList.of( 10, 20, 30, 40 ).iterator() ) ),
      hasSize( 4 ) );
  }

  @Test
  public void testHashCode() {
    assertEquals( registeredFunction.hashCode(),
      Objects.hash( PLUGIN_ID, FUNCTION_CLASS_NAME, registeredFunction.getConfig() ) );
  }

  @Test
  public void testEquals() {
    RegisteredMapPartitionsFunction otherFunction =
      new RegisteredMapPartitionsFunction<Integer, UUID>( "test", "test", ImmutableMap.of() );
    assertNotEquals( otherFunction, registeredFunction );
    assertNotNull( registeredFunction );

    otherFunction = new RegisteredMapPartitionsFunction( PLUGIN_ID, configurableFunction );
    assertEquals( registeredFunction, otherFunction );
    assertEquals( otherFunction.toString(), registeredFunction.toString() );
  }

  @Test
  @SuppressWarnings( "unchecked" )
  public void serializable() throws Exception {
    ByteArrayOutputStream outputBuffer = new ByteArrayOutputStream();
    ObjectOutputStream outputStream = new ObjectOutputStream( outputBuffer );

    outputStream.writeObject( registeredFunction );

    ObjectInputStream inputStream = new ObjectInputStream( new ByteArrayInputStream( outputBuffer.toByteArray() ) );
    RegisteredMapPartitionsFunction<Object, Object> readFunction =
      (RegisteredMapPartitionsFunction) inputStream.readObject();

    assertThat( registeredFunction, equalTo( readFunction ) );
  }
}
