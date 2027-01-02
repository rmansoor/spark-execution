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

package com.pentaho.di.engine.spark.daemon.config;

import org.springframework.beans.factory.BeanFactory;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;

import com.crosswalkdata.di.engine.spark.daemon.DriverToken;
import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import jakarta.websocket.HandshakeResponse;
import jakarta.websocket.server.HandshakeRequest;
import jakarta.websocket.server.ServerEndpointConfig;

/**
 * SpringBootConfigurator
 * <p>
 * Custom configurator to enable the ContextLoaderListener.
 */
public class SpringBootConfigurator extends ServerEndpointConfig.Configurator implements ApplicationContextAware {

  /**
   * Spring application context.
   */
  private static volatile BeanFactory context;

  @Override
  public <T> T getEndpointInstance( Class<T> clazz ) throws InstantiationException {
    return context.getBean( clazz );
  }

  /**
   * Records whether the connection showed the driver token (S2): the endpoint refuses driver messages without it when
   * the daemon has a token. The user properties are the connection's own (Tomcat copies them per handshake).
   */
  @Override
  public void modifyHandshake( ServerEndpointConfig sec, HandshakeRequest request, HandshakeResponse response ) {
    super.modifyHandshake( sec, request, response );
    String expected = context == null ? null
      : DriverToken.expected( context.getBean( ApplicationProperties.class ).getDriverTokenSecretRef() );
    sec.getUserProperties().put( DriverToken.AUTHENTICATED,
      expected != null && DriverToken.matches( expected, DriverToken.presented( request.getHeaders() ) ) );
  }

  @Override
  public void setApplicationContext( ApplicationContext applicationContext ) {
    SpringBootConfigurator.context = applicationContext;
  }
}
