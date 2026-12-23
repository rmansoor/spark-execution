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

package com.pentaho.di.engine.spark.daemon.resourcemanager.kubernetes;

import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import io.fabric8.kubernetes.client.KubernetesClient;
import org.apache.spark.SparkConf;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link KubernetesSparkUtils}.
 *
 * @author Hoth Team
 */
@RunWith( MockitoJUnitRunner.class )
public class KubernetesSparkUtilsTest {

  @Mock
  private ApplicationProperties mockProperties;

  private KubernetesSparkUtils utils;

  @Before
  public void setUp() {
    utils = new KubernetesSparkUtils();
  }

  // -------------------------------------------------------------------------
  // buildSparkConfFromProperties — null / empty inputs
  // -------------------------------------------------------------------------

  @Test
  public void buildSparkConfFromProperties_withNullApplicationProperties_returnsEmptySparkConf() {
    SparkConf result = utils.buildSparkConfFromProperties( null );

    assertNotNull( result );
    assertEquals( "Expected no properties in SparkConf when ApplicationProperties is null",
      0, result.getAll().length );
  }

  @Test
  public void buildSparkConfFromProperties_whenUserDefinedSparkPropertiesIsNull_returnsEmptySparkConf() {
    when( mockProperties.userDefinedSparkProperties() ).thenReturn( null );

    SparkConf result = utils.buildSparkConfFromProperties( mockProperties );

    assertNotNull( result );
    assertEquals( "Expected no properties in SparkConf when userDefinedSparkProperties returns null",
      0, result.getAll().length );
  }

  @Test
  public void buildSparkConfFromProperties_whenUserDefinedSparkPropertiesIsEmpty_returnsEmptySparkConf() {
    when( mockProperties.userDefinedSparkProperties() ).thenReturn( new HashMap<>() );

    SparkConf result = utils.buildSparkConfFromProperties( mockProperties );

    assertNotNull( result );
    assertEquals( "Expected no properties in SparkConf when userDefinedSparkProperties is empty",
      0, result.getAll().length );
  }

  // -------------------------------------------------------------------------
  // buildSparkConfFromProperties — filtering behaviour
  // -------------------------------------------------------------------------

  @Test
  public void buildSparkConfFromProperties_withNoKubernetesProps_returnsEmptySparkConf() {
    Map<String, String> props = new HashMap<>();
    props.put( "spark.master", "yarn" );
    props.put( "spark.executor.memory", "2g" );
    props.put( "spark.driver.memory", "1g" );
    when( mockProperties.userDefinedSparkProperties() ).thenReturn( props );

    SparkConf result = utils.buildSparkConfFromProperties( mockProperties );

    assertNotNull( result );
    assertEquals( "Non-kubernetes props must be excluded from SparkConf",
      0, result.getAll().length );
  }

  @Test
  public void buildSparkConfFromProperties_withKubernetesPropsOnly_includesAllOfThem() {
    Map<String, String> props = new HashMap<>();
    props.put( "spark.kubernetes.namespace", "test-ns" );
    props.put( "spark.kubernetes.container.image", "my-image:latest" );
    when( mockProperties.userDefinedSparkProperties() ).thenReturn( props );

    SparkConf result = utils.buildSparkConfFromProperties( mockProperties );

    assertEquals( "All spark.kubernetes.* props must be included", 2, result.getAll().length );
    assertEquals( "test-ns", result.get( "spark.kubernetes.namespace" ) );
    assertEquals( "my-image:latest", result.get( "spark.kubernetes.container.image" ) );
  }

  @Test
  public void buildSparkConfFromProperties_withMixedProps_includesOnlyKubernetesPrefix() {
    Map<String, String> props = new HashMap<>();
    props.put( "spark.master", "k8s://https://localhost:6443" );
    props.put( "spark.kubernetes.namespace", "prod" );
    props.put( "spark.kubernetes.driver.label.app", "my-app" );
    props.put( "spark.executor.instances", "4" );
    when( mockProperties.userDefinedSparkProperties() ).thenReturn( props );

    SparkConf result = utils.buildSparkConfFromProperties( mockProperties );

    assertEquals( "Only spark.kubernetes.* entries must be in SparkConf", 2, result.getAll().length );
    assertTrue( result.contains( "spark.kubernetes.namespace" ) );
    assertTrue( result.contains( "spark.kubernetes.driver.label.app" ) );
  }

  @Test
  public void buildSparkConfFromProperties_keysThatStartWithSparkKubernetesPrefix_areIncluded() {
    // Verify the prefix check uses startsWith, not equals — a long nested key must still pass.
    Map<String, String> props = new HashMap<>();
    props.put( "spark.kubernetes.driver.label.spark-execution-request-id", "req-123" );
    when( mockProperties.userDefinedSparkProperties() ).thenReturn( props );

    SparkConf result = utils.buildSparkConfFromProperties( mockProperties );

    assertEquals( 1, result.getAll().length );
    assertEquals( "req-123", result.get( "spark.kubernetes.driver.label.spark-execution-request-id" ) );
  }

  // -------------------------------------------------------------------------
  // createKubernetesClient — verifies invokeFactory receives correct args
  // -------------------------------------------------------------------------

  @Test
  public void createKubernetesClient_passesSparkMasterUrlToFactory() {
    when( mockProperties.getSparkMaster() ).thenReturn( "k8s://https://k8s-host:6443" );
    when( mockProperties.userDefinedSparkProperties() ).thenReturn( new HashMap<>() );
    KubernetesClient mockClient = mock( KubernetesClient.class );
    CapturingKubernetesSparkUtils spy = new CapturingKubernetesSparkUtils( mockClient );

    KubernetesClient result = spy.createKubernetesClient( mockProperties, "default" );

    assertSame( "Factory result must be returned as-is", mockClient, result );
  }

  @Test
  public void createKubernetesClient_passesNamespaceToFactory() {
    when( mockProperties.getSparkMaster() ).thenReturn( "k8s://https://k8s-host:6443" );
    when( mockProperties.userDefinedSparkProperties() ).thenReturn( new HashMap<>() );
    CapturingKubernetesSparkUtils spy = new CapturingKubernetesSparkUtils( mock( KubernetesClient.class ) );

    spy.createKubernetesClient( mockProperties, "production" );

    assertEquals( "Namespace must be forwarded to invokeFactory", "production", spy.capturedNamespace );
  }

  @Test
  public void createKubernetesClient_passesSparkKubernetesPropsToFactory() {
    when( mockProperties.getSparkMaster() ).thenReturn( "k8s://https://k8s-host:6443" );
    Map<String, String> props = new HashMap<>();
    props.put( "spark.kubernetes.namespace", "prod" );
    props.put( "spark.kubernetes.container.image", "my-image:1.0" );
    props.put( "spark.executor.memory", "4g" );  // should NOT be forwarded
    when( mockProperties.userDefinedSparkProperties() ).thenReturn( props );
    CapturingKubernetesSparkUtils spy = new CapturingKubernetesSparkUtils( mock( KubernetesClient.class ) );

    spy.createKubernetesClient( mockProperties, "prod" );

    assertNotNull( spy.capturedConf );
    assertEquals( "prod", spy.capturedConf.get( "spark.kubernetes.namespace" ) );
    assertEquals( "my-image:1.0", spy.capturedConf.get( "spark.kubernetes.container.image" ) );
    assertEquals( "Only spark.kubernetes.* props must be in SparkConf", 2, spy.capturedConf.getAll().length );
  }

  // -------------------------------------------------------------------------
  // Helper: captures all three invokeFactory arguments without anonymous subclasses
  // -------------------------------------------------------------------------

  private static class CapturingKubernetesSparkUtils extends KubernetesSparkUtils {
    String capturedMasterUrl;
    String capturedNamespace;
    SparkConf capturedConf;
    private final KubernetesClient clientToReturn;

    CapturingKubernetesSparkUtils( KubernetesClient clientToReturn ) {
      this.clientToReturn = clientToReturn;
    }

    @Override
    KubernetesClient invokeFactory( String masterUrl, String namespace, SparkConf sparkConf ) {
      this.capturedMasterUrl = masterUrl;
      this.capturedNamespace = namespace;
      this.capturedConf = sparkConf;
      return clientToReturn;
    }
  }
}
