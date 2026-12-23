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

package com.pentaho.di.engine.spark.plugintype;

import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import org.apache.spark.api.java.JavaSparkContext;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.pentaho.di.core.KettleClientEnvironment;
import org.pentaho.di.core.exception.KettlePluginClassMapException;
import org.pentaho.di.core.plugins.JarFileAnnotationPlugin;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.step.StepMeta;

import java.io.File;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.Assert.assertThrows;

public class SparkOperationMappingPluginTypeTest {
  private final SparkOperationMappingPluginType sparkOperationMappingPluginType =
    SparkOperationMappingPluginType.getInstance();

  @BeforeClass
  public static void setUpBeforeClass() throws Exception {
    KettleClientEnvironment.init();
  }

  @Test
  public void testGetAnnotatedOperationsMap_EmptyList() {
    List<JarFileAnnotationPlugin> jars = new ArrayList<>();

    Map<String, Class<?>> stepIdClassMap = sparkOperationMappingPluginType.getAnnotatedOperationsMap( jars );
    Assert.assertTrue( stepIdClassMap.isEmpty() );
  }

  @Test
  public void testGetAnnotatedOperationsMap_NullList() {
    Map<String, Class<?>> stepIdClassMap = sparkOperationMappingPluginType.getAnnotatedOperationsMap( null );
    Assert.assertTrue( stepIdClassMap.isEmpty() );
  }

  @Test
  public void testGetAnnotatedOperationsMap_NonSparkAnnotationClass() throws Exception {
    List<JarFileAnnotationPlugin> jars = new ArrayList<>();
    jars.add( new JarFileAnnotationPlugin( ExampleOp3.class.getName(),
      new File( "example-op3.jar" ).toURI().toURL(),
      new File( "plugins" ).toURI().toURL() ) );
    Map<String, Class<?>> stepIdClassMap = sparkOperationMappingPluginType.getAnnotatedOperationsMap( jars );
    Assert.assertTrue( stepIdClassMap.isEmpty() );
  }

  @Test
  public void testGetAnnotatedOperationsMap_SingleJar() throws Exception {
    List<JarFileAnnotationPlugin> jars = new ArrayList<>();
    jars.add( new JarFileAnnotationPlugin( ExampleOp1.class.getName(),
      new File( "example-op1.jar" ).toURI().toURL(),
      new File( "plugins" ).toURI().toURL() ) );

    Map<String, Class<?>> stepIdClassMap = sparkOperationMappingPluginType.getAnnotatedOperationsMap( jars );

    Assert.assertNotNull( stepIdClassMap );
    Assert.assertTrue( stepIdClassMap.containsKey( "stepId1" ) );
    Assert.assertEquals( ExampleOp1.class, stepIdClassMap.get( "stepId1" ) );
  }

  @Test
  public void testGetAnnotatedOperationsMap_MultipleJars() throws Exception {
    List<JarFileAnnotationPlugin> jars = new ArrayList<>();
    jars.add( new JarFileAnnotationPlugin( ExampleOp1.class.getName(),
      new File( "example-op1.jar" ).toURI().toURL(),
      new File( "plugins" ).toURI().toURL() ) );
    jars.add( new JarFileAnnotationPlugin( ExampleOp2.class.getName(),
      new File( "example-op2.jar" ).toURI().toURL(),
      new File( "plugins" ).toURI().toURL() ) );

    Map<String, Class<?>> stepIdClassMap = sparkOperationMappingPluginType.getAnnotatedOperationsMap( jars );

    Assert.assertNotNull( stepIdClassMap );
    Assert.assertEquals( ExampleOp1.class, stepIdClassMap.get( "stepId1" ) );
    Assert.assertEquals( ExampleOp2.class, stepIdClassMap.get( "stepId2" ) );
  }

  @Test
  public void testGetAnnotatedOperationsMap_MultipleJarsWithOneIncorrectJar() throws Exception {
    List<JarFileAnnotationPlugin> jars = new ArrayList<>();
    jars.add( new JarFileAnnotationPlugin( ExampleOp1.class.getName(),
      new File( "example-op1.jar" ).toURI().toURL(),
      new File( "plugins" ).toURI().toURL() ) );
    jars.add( new JarFileAnnotationPlugin( ExampleOp3.class.getName(),
      new File( "example-op3.jar" ).toURI().toURL(),
      new File( "plugins" ).toURI().toURL() ) );
    jars.add( new JarFileAnnotationPlugin( ExampleOp2.class.getName(),
      new File( "example-op2.jar" ).toURI().toURL(),
      new File( "plugins" ).toURI().toURL() ) );

    Map<String, Class<?>> stepIdClassMap = sparkOperationMappingPluginType.getAnnotatedOperationsMap( jars );
    Assert.assertNotNull( stepIdClassMap );
    Assert.assertEquals( ExampleOp1.class, stepIdClassMap.get( "stepId1" ) );
    Assert.assertEquals( ExampleOp2.class, stepIdClassMap.get( "stepId2" ) );
    Assert.assertFalse( stepIdClassMap.containsKey( "stepId3" ) );
  }

  @Test
  public void testGetOperationFactoryByStepId() throws Exception {
    Map<String, Class<?>> stepIdClassMap = new HashMap<>();
    stepIdClassMap.put( "stepId1", ExampleOp1.class );
    SparkOperationFactory factory =
      sparkOperationMappingPluginType.getOperationFactoryByStepId( stepIdClassMap, "stepId1" );
    Assert.assertNotNull( factory );
    Assert.assertEquals( factory.getClass(), ExampleOp1.factory().getClass() );

    factory = sparkOperationMappingPluginType.getOperationFactoryByStepId( "stepId3" );
    Assert.assertNull( factory );

    stepIdClassMap.put( "stepId2", ExampleOp2.class );
    factory = sparkOperationMappingPluginType.getOperationFactoryByStepId( stepIdClassMap, "stepId1" );
    Assert.assertNotNull( factory );
    Assert.assertEquals( factory.getClass(), ExampleOp2.customMethod().getClass() );
  }

  @Test
  public void testGetOperationFactoryByStepId_NoFactory() {
    Map<String, Class<?>> stepIdClassMap = new HashMap<>();
    stepIdClassMap.put( "stepId4", ExampleOp4.class );
    assertThrows( KettlePluginClassMapException.class,
      () -> sparkOperationMappingPluginType.getOperationFactoryByStepId( stepIdClassMap, "stepId4" ) );
  }

  @SparkOperationMapping( stepIds = { "stepId1" } )
  public static class ExampleOp1 extends BaseSparkOperation {

    public ExampleOp1( Operation operation, Transformation transformation, StepMeta stepMeta,
                       JavaSparkContext javaSparkContext, ExecutionContext executionContext ) {
      super( operation );
    }

    public static SparkOperationFactory factory() {
      return new SparkOperationFactory( ExampleOp1::new );
    }

    @Override
    public void apply( Subscriber subscriber ) {

    }

    @Override
    public Optional<Operation> getLogicalOperation() {
      return super.getLogicalOperation();
    }
  }

  @SparkOperationMapping( stepIds = { "stepId2" }, factoryMethod = "customMethod" )
  public static class ExampleOp2 extends BaseSparkOperation {
    public ExampleOp2( Operation operation, Transformation transformation, StepMeta stepMeta,
                       JavaSparkContext javaSparkContext, ExecutionContext executionContext ) {
      super( operation );
    }

    public static SparkOperationFactory customMethod() {
      return new SparkOperationFactory( ExampleOp2::new );
    }

    @Override
    public void apply( Subscriber subscriber ) {

    }

    @Override
    public Optional<Operation> getLogicalOperation() {
      return super.getLogicalOperation();
    }
  }

  public static class ExampleOp3 {

  }

  @SparkOperationMapping( stepIds = { "stepId4" } )
  public static class ExampleOp4 {

  }
}
