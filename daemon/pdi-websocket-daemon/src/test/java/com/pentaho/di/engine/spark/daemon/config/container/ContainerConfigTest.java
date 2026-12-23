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

package com.pentaho.di.engine.spark.daemon.config.container;

import org.apache.catalina.connector.Connector;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.springframework.boot.web.embedded.tomcat.TomcatConnectorCustomizer;
import org.springframework.boot.web.embedded.tomcat.TomcatServletWebServerFactory;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;


@RunWith( MockitoJUnitRunner.class )
public class ContainerConfigTest {
  List<ConnectorConfigService> configServices;
  @Mock ConnectorConfigService httpSvc, sslSvc;
  @Mock TomcatServletWebServerFactory tomcatContainer;
  @Captor ArgumentCaptor<TomcatConnectorCustomizer> connectorCustomizerCaptor;
  @Captor ArgumentCaptor<TomcatConnectorCustomizer> connectorCustomizerCaptor2;
  @Captor ArgumentCaptor<Connector> connectorCaptor;
  @Mock Connector httpConnector, sslConnector;


  ContainerConfig containerConfig;

  @Before
  public void before() {
    configServices = new ArrayList<>();
    configServices.add( httpSvc );
    configServices.add( sslSvc );
    containerConfig = new ContainerConfig( configServices );

    when( httpSvc.port() ).thenReturn( 80 );
    when( sslSvc.port() ).thenReturn( 443 );
  }

  @Test
  public void testJustOneConnector() {
    // tests customization of a single connector does not apply customization using
    // additional connectorConfigServices.
    when( httpSvc.shouldApply() ).thenReturn( true );
    when( sslSvc.shouldApply() ).thenReturn( false );

    containerConfig.customize( tomcatContainer );

    verify( tomcatContainer, times( 1 ) )
      .addConnectorCustomizers( connectorCustomizerCaptor.capture() );
    TomcatConnectorCustomizer customizer = connectorCustomizerCaptor.getValue();
    customizer.customize( httpConnector );
    verify( httpSvc, times( 1 ) ).apply( tomcatContainer, httpConnector );
    verify( sslSvc, times( 0 ) ).apply( any(), any() );
  }

  @Test
  public void testTwoConnectors() {
    when( httpSvc.shouldApply() ).thenReturn( true );
    when( sslSvc.shouldApply() ).thenReturn( true );

    containerConfig.customize( tomcatContainer );

    verify( tomcatContainer, times( 1 ) )
      .addConnectorCustomizers( connectorCustomizerCaptor.capture() );
    TomcatConnectorCustomizer customizer = connectorCustomizerCaptor.getValue();
    customizer.customize( httpConnector );
    verify( httpSvc, times( 1 ) ).apply( tomcatContainer, httpConnector );

    verify( tomcatContainer ).addAdditionalTomcatConnectors( connectorCaptor.capture() );
    verify( sslSvc, times( 1 ) ).apply( tomcatContainer, connectorCaptor.getValue() );
  }

  @Test
  public void testNoConnectors() {
    // no connectors violates preconditions.
    when( httpSvc.shouldApply() ).thenReturn( false );
    when( sslSvc.shouldApply() ).thenReturn( false );
    assertThrows( IllegalArgumentException.class, () -> containerConfig.customize( tomcatContainer ) );
  }
}
