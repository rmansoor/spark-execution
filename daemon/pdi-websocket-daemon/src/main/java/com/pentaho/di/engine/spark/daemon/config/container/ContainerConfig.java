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

import com.google.common.base.Preconditions;
import com.pentaho.di.engine.spark.daemon.config.MessageLoader;
import org.apache.catalina.connector.Connector;
import org.springframework.boot.web.embedded.tomcat.ConnectorStartFailedException;
import org.springframework.boot.web.embedded.tomcat.TomcatServletWebServerFactory;
import org.springframework.boot.web.server.WebServerFactoryCustomizer;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Applies startup configuration customization to the servlet container.
 * E.g. {@link UnencryptedConnectorConfig} will configure an unencrypted
 * connector if an http port is specified in application.properties.
 * <p>
 * Any {@link ConnectorConfigService} implementation will automatically
 * be loaded and applied to the ServletContainer.
 */
@Component
public class ContainerConfig implements WebServerFactoryCustomizer<TomcatServletWebServerFactory> {
  private static final MessageLoader MESSAGE_LOADER = new MessageLoader( ContainerConfig.class );
  //messages
  private static final String EXPECTED_TOMCAT_EMBEDDED_SRVLET_CONTAINER =
    "ContainerConfig.ExpectedTomcatEmbeddedServletContainer";
  private static final String NO_SRV_DAEMON_DEFINED = "ContainerConfig.NoDaemonServicesDefined";
  private final List<ConnectorConfigService> connectorConfigService;

  @SuppressWarnings( "SpringJavaAutowiringInspection" )
  public ContainerConfig( List<ConnectorConfigService> connectorConfigService ) {
    this.connectorConfigService = connectorConfigService;
  }

  @Override
  public void customize( TomcatServletWebServerFactory container ) {
    Preconditions.checkArgument( container instanceof TomcatServletWebServerFactory,
      MESSAGE_LOADER.get( EXPECTED_TOMCAT_EMBEDDED_SRVLET_CONTAINER ) );
    Preconditions.checkNotNull( connectorConfigService );

    // get the connectorConfigurations that actually need to be applied.
    List<ConnectorConfigService> applicableConnectorConfigServices = connectorConfigService.stream()
      .filter( ConnectorConfigService::shouldApply ).collect( Collectors.toList() );
    Preconditions.checkArgument( !applicableConnectorConfigServices.isEmpty(),
      MESSAGE_LOADER.get( NO_SRV_DAEMON_DEFINED ) );

    TomcatServletWebServerFactory tomcatContainer =
      (TomcatServletWebServerFactory) container;

    // assign the "default" connector to the first service
    tomcatContainer.addConnectorCustomizers(
      connector -> applicableConnectorConfigServices.get( 0 ).apply( container, connector ) );


    int numberPortsRequired = (int) applicableConnectorConfigServices.stream()
      .map( ConnectorConfigService::port )
      .distinct()
      .count();

    // create and configure a connector for each additional port required.
    IntStream.range( 1, numberPortsRequired )
      .forEach( i -> {
        try {
          Connector connector = new Connector( TomcatServletWebServerFactory.DEFAULT_PROTOCOL );
          tomcatContainer.addAdditionalTomcatConnectors( connector );
          connectorConfigService.get( i ).apply( container, connector );
        } catch ( Exception e ) {
          throw new ConnectorStartFailedException( connectorConfigService.get( i ).port() );
        }
      } );
  }

}
