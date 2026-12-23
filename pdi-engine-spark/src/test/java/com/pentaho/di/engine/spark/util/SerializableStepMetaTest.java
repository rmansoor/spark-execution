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
import com.google.common.io.Resources;
import com.pentaho.di.engine.spark.SystemManager;
import com.pentaho.di.engine.spark.impl.repository.TransformationRepository;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;
import org.mockito.InOrder;
import org.pentaho.di.core.logging.DefaultLogLevel;
import org.pentaho.di.core.logging.LogLevel;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.repository.StringObjectId;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThat;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;

/**
 * Created by hudak on 4/4/17.
 */
public class SerializableStepMetaTest {

  private static final String TRANSFORMATION_ID = "transformationID";
  private TransMeta transMeta;

  @Before
  public void setUp() throws Exception {
    transMeta = new TransMeta( Resources.getResource( "fileInFilter.ktr" ).getFile() );
  }

  @Test
  public void fromTransMeta() {
    // Add environment variables to TransMeta
    ImmutableMap<String, String> variables = ImmutableMap.of( "dimension", "C-137" );
    transMeta.injectVariables( variables );

    for ( StepMeta stepMeta : transMeta.getSteps() ) {
      StepMeta result = testReadWrite( stepMeta );

      TransMeta parentTransMeta = result.getParentTransMeta();
      variables.forEach( ( name, value ) -> assertThat( parentTransMeta.getVariable( name ), is( value ) ) );
    }
  }

  @Ignore // causes an error when run as part of the full class test, but not individually.
  // need
  @Test
  public void fromStepMeta() {
    transMeta.getSteps().forEach( stepMeta -> {
      stepMeta = (StepMeta) stepMeta.clone();
      stepMeta.setParentTransMeta( null );
      testReadWrite( stepMeta );
    } );
  }

  @Test
  public void serializationSetsTransMetaLogLevelBasedOnDefaultLogLevel() throws IOException, ClassNotFoundException {
    DefaultLogLevel.setLogLevel( LogLevel.ROWLEVEL );

    SerializableStepMeta ssm = new SerializableStepMeta( transMeta.getStep( 0 ) );
    ByteArrayOutputStream ser = ser( ssm );
    DefaultLogLevel.setLogLevel( LogLevel.NOTHING );

    SerializableStepMeta deser = deser( ser );
    assertThat( deser.getStepMeta().getParentTransMeta().getLogLevel(),
      is( LogLevel.ROWLEVEL ) );
  }

  @Test
  public void testInitOrder() throws Exception {
    // https://jira.pentaho.com/browse/BACKLOG-23083
    SystemManager sm = mock( SystemManager.class );
    SystemManager.instance.set( sm );

    SerializableStepMeta ssm = new SerializableStepMeta( transMeta.getStep( 0 ) );

    ObjectInputStream ois = mock( ObjectInputStream.class );
    try {
      ssm.readObjectInternal( ois );
    } catch ( IOException e ) {
      // this is fine- we're just verifying init order
    }
    InOrder inOrder = inOrder( sm, ois );
    inOrder.verify( sm ).initializeOnce();
    inOrder.verify( ois ).defaultReadObject();
  }

  @Test
  public void testSerializableWithRepository() throws Exception {
    Transformation transformation = TransMetaConverter.convert( transMeta );
    TransformationRepository repository = new TransformationRepository();
    repository.addTransformation( TRANSFORMATION_ID, transformation );
    transMeta.setRepository( repository );

    for ( StepMeta step : transMeta.getSteps() ) {
      SerializableStepMeta ssm = new SerializableStepMeta( step );
      ByteArrayOutputStream ser = ser( ssm );
      SerializableStepMeta deser = deser( ser );

      assertNotNull( deser.getStepMeta().getParentTransMeta().getRepository() );
      assertNotNull( deser.getStepMeta().getParentTransMeta().getRepository()
        .loadTransformation( new StringObjectId( TRANSFORMATION_ID ), null ) );
    }
  }

  @Test
  public void testSerializableWithEmptyRepository() throws Exception {
    TransformationRepository repository = TransformationRepository.emptyRepository();
    transMeta.setRepository( repository );

    SerializableStepMeta ssm = new SerializableStepMeta( transMeta.getStep( 0 ) );
    ByteArrayOutputStream ser = ser( ssm );
    SerializableStepMeta deser = deser( ser );

    assertNull( deser.getStepMeta().getParentTransMeta().getRepository() );
  }

  private StepMeta testReadWrite( StepMeta stepMeta ) {
    SerializableStepMeta delegate = new SerializableStepMeta( stepMeta );

    StepMeta result;
    try {
      result = roundTrip( delegate ).getStepMeta();
    } catch ( Exception e ) {
      throw new AssertionError( e );
    }

    assertThat( result.getName(), equalTo( stepMeta.getName() ) );
    assertThat( result.getStepMetaInterface(), notNullValue() );
    return result;
  }


  @SuppressWarnings( "unchecked" )
  private <T> T roundTrip( T object ) throws IOException, ClassNotFoundException {
    return deser( ser( object ) );
  }

  @SuppressWarnings( "unchecked" )
  private <T> T deser( ByteArrayOutputStream outputStream ) throws IOException, ClassNotFoundException {
    ByteArrayInputStream inputStream = new ByteArrayInputStream( outputStream.toByteArray() );
    ObjectInputStream objectInputStream = new ObjectInputStream( inputStream );
    return (T) objectInputStream.readObject();
  }

  private <T> ByteArrayOutputStream ser( T object ) throws IOException {
    ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    ObjectOutputStream objectOutputStream = new ObjectOutputStream( outputStream );
    objectOutputStream.writeObject( object );
    return outputStream;
  }
}
