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
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.logging.LogChannelInterfaceFactory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.Iterator;
import java.util.UUID;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;


/**
 * Created by hudak on 3/22/17.
 */
@RunWith( MockitoJUnitRunner.class )
public class RegisteredFunctionTest {
  public static final String PLUGIN_ID = "Plugin_ID";
  private RegisteredFunction<Integer, Iterator<UUID>> registeredFunction;
  @Mock private LogChannelInterface logChannel;
  private LogChannelInterfaceFactory backupLogFactory;

  @Before
  public void setUp() throws Exception {
    ConfigurableUUIDGenerator configurableFunction = new ConfigurableUUIDGenerator();

    backupLogFactory = ConfigurableFunction.logChannelFactory;
    ConfigurableFunction.logChannelFactory = mock( LogChannelInterfaceFactory.class );
    lenient().when( ConfigurableFunction.logChannelFactory.create( ConfigurableUUIDGenerator.class ) )
      .thenReturn( logChannel );

    registeredFunction = new RegisteredFunction<>( PLUGIN_ID, configurableFunction );
  }

  @After
  public void tearDown() {
    ConfigurableFunction.logChannelFactory = backupLogFactory;
  }

  @Test
  public void callFunction() throws Exception {
    assertEquals( 30, ImmutableList.copyOf( registeredFunction.call( 30 ) ).size() );
    assertEquals( 50, ImmutableList.copyOf( registeredFunction.call( 50 ) ).size() );
  }

  @Test
  @SuppressWarnings( "unchecked" )
  public void serializable() throws Exception {
    ByteArrayOutputStream outputBuffer = new ByteArrayOutputStream();
    ObjectOutputStream outputStream = new ObjectOutputStream( outputBuffer );

    outputStream.writeObject( registeredFunction );

    ObjectInputStream inputStream = new ObjectInputStream( new ByteArrayInputStream( outputBuffer.toByteArray() ) );
    RegisteredFunction<Object, Object> readFunction = (RegisteredFunction<Object, Object>) inputStream.readObject();

    assertEquals( registeredFunction, readFunction );
  }
}
