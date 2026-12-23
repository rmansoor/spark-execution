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

package com.pentaho.di.engine.spark.daemon.resourcemanager.factory;

import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.DefaultSparkResourceManagerService;
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.KubernetesSparkResourceManagerService;
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.YarnSparkResourceManagerService;
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.SparkResourceManagerService;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.Assert.assertNotNull;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link SparkResourceManagerFactory}.
 *
 * @author Hoth Team
 */
@RunWith( MockitoJUnitRunner.class )
public class SparkResourceManagerFactoryTest {

  @Mock
  private ApplicationProperties config;

  private SparkResourceManagerFactory sparkResourceManagerFactory;

  @Before
  public void setUp() {
    sparkResourceManagerFactory = new SparkResourceManagerFactory();
  }

  // =========================================================================
  // Kubernetes master → KubernetesSparkResourceManagerService
  // =========================================================================

  @Test
  public void testGetSparkResourceManagerService_WithK8sHostPortMaster_ReturnsKubernetesService() {
    when( config.getSparkMaster() ).thenReturn( "k8s://kubernetes.default.svc.cluster.local:443" );

    SparkResourceManagerService service = sparkResourceManagerFactory.sparkResourceManagerService( config );

    assertNotNull( service );
    assertThat( service, instanceOf( KubernetesSparkResourceManagerService.class ) );
  }

  @Test
  public void testGetSparkResourceManagerService_WithK8sIpPortMaster_ReturnsKubernetesService() {
    when( config.getSparkMaster() ).thenReturn( "k8s://192.168.1.100:6443" );

    SparkResourceManagerService service = sparkResourceManagerFactory.sparkResourceManagerService( config );

    assertNotNull( service );
    assertThat( service, instanceOf( KubernetesSparkResourceManagerService.class ) );
  }

  @Test
  public void testGetSparkResourceManagerService_WithK8sHttpUrlMaster_ReturnsKubernetesService() {
    when( config.getSparkMaster() ).thenReturn( "k8s://http://kubernetes.default.svc.cluster.local:443" );

    SparkResourceManagerService service = sparkResourceManagerFactory.sparkResourceManagerService( config );

    assertNotNull( service );
    assertThat( service, instanceOf( KubernetesSparkResourceManagerService.class ) );
  }

  @Test
  public void testGetSparkResourceManagerService_WithK8sLocalhostMaster_ReturnsKubernetesService() {
    when( config.getSparkMaster() ).thenReturn( "k8s://localhost:8080" );

    SparkResourceManagerService service = sparkResourceManagerFactory.sparkResourceManagerService( config );

    assertNotNull( service );
    assertThat( service, instanceOf( KubernetesSparkResourceManagerService.class ) );
  }

  // =========================================================================
  // Non-Kubernetes masters → DefaultSparkResourceManagerService
  // =========================================================================

  @Test
  public void testGetSparkResourceManagerService_WithLocalMaster_ReturnsDefaultService() {
    when( config.getSparkMaster() ).thenReturn( "local" );

    SparkResourceManagerService service = sparkResourceManagerFactory.sparkResourceManagerService( config );

    assertNotNull( service );
    assertThat( service, instanceOf( DefaultSparkResourceManagerService.class ) );
  }

  @Test
  public void testGetSparkResourceManagerService_WithLocalStarMaster_ReturnsDefaultService() {
    when( config.getSparkMaster() ).thenReturn( "local[*]" );

    SparkResourceManagerService service = sparkResourceManagerFactory.sparkResourceManagerService( config );

    assertNotNull( service );
    assertThat( service, instanceOf( DefaultSparkResourceManagerService.class ) );
  }

  @Test
  public void testGetSparkResourceManagerService_WithYarnMaster_ReturnsYarnService() {
    when( config.getSparkMaster() ).thenReturn( "yarn" );

    SparkResourceManagerService service = sparkResourceManagerFactory.sparkResourceManagerService( config );

    assertNotNull( service );
    assertThat( service, instanceOf( YarnSparkResourceManagerService.class ) );
  }

  @Test
  public void testGetSparkResourceManagerService_WithSparkStandaloneMaster_ReturnsDefaultService() {
    when( config.getSparkMaster() ).thenReturn( "spark://host:7077" );

    SparkResourceManagerService service = sparkResourceManagerFactory.sparkResourceManagerService( config );

    assertNotNull( service );
    assertThat( service, instanceOf( DefaultSparkResourceManagerService.class ) );
  }

  // =========================================================================
  // Edge cases → DefaultSparkResourceManagerService
  // =========================================================================

  @Test
  public void testGetSparkResourceManagerService_WithNullMaster_ReturnsDefaultService() {
    when( config.getSparkMaster() ).thenReturn( null );

    SparkResourceManagerService service = sparkResourceManagerFactory.sparkResourceManagerService( config );

    assertNotNull( service );
    assertThat( "null sparkMaster must fall back to DefaultSparkResourceManagerService",
      service, instanceOf( DefaultSparkResourceManagerService.class ) );
  }

  @Test
  public void testGetSparkResourceManagerService_WithEmptyMaster_ReturnsDefaultService() {
    when( config.getSparkMaster() ).thenReturn( "" );

    SparkResourceManagerService service = sparkResourceManagerFactory.sparkResourceManagerService( config );

    assertNotNull( service );
    assertThat( service, instanceOf( DefaultSparkResourceManagerService.class ) );
  }

  @Test
  public void testGetSparkResourceManagerService_WithInvalidK8sPrefix_ReturnsDefaultService() {
    // "k8sx://" must NOT be treated as Kubernetes
    when( config.getSparkMaster() ).thenReturn( "k8sx://kubernetes.default.svc.cluster.local:443" );

    SparkResourceManagerService service = sparkResourceManagerFactory.sparkResourceManagerService( config );

    assertNotNull( service );
    assertThat( "k8sx:// must not be treated as a Kubernetes master", service,
      instanceOf( DefaultSparkResourceManagerService.class ) );
  }

  @Test
  public void testGetSparkResourceManagerService_WithUpperCaseK8sPrefix_ReturnsDefaultService() {
    // isKubernetes is case-sensitive — "K8S://" must NOT match
    when( config.getSparkMaster() ).thenReturn( "K8S://kubernetes.default.svc.cluster.local:443" );

    SparkResourceManagerService service = sparkResourceManagerFactory.sparkResourceManagerService( config );

    assertNotNull( service );
    assertThat( "K8S:// (upper-case) must not be treated as a Kubernetes master", service,
      instanceOf( DefaultSparkResourceManagerService.class ) );
  }
}
