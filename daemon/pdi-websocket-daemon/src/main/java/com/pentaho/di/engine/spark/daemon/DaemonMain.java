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

package com.pentaho.di.engine.spark.daemon;

import com.pentaho.di.engine.spark.daemon.config.MessageLoader;
import com.pentaho.di.engine.spark.daemon.config.SpringBootConfigurator;
import com.pentaho.di.engine.spark.daemon.spark.RequestServerEndpoint;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.web.socket.server.standard.ServerEndpointExporter;

/**
 * Created by ccaspanello on 7/31/17.
 */
@SpringBootApplication
public class DaemonMain {
  private static final Logger LOG = LoggerFactory.getLogger( DaemonMain.class );
  private static final MessageLoader MESSAGES_LOADER = new MessageLoader( DaemonMain.class );

  //messages keys
  private static final String STARTING_DAEMON_ERROR = "DaemonMain.StartingDaemonError";

  public static void main( String[] args ) {

    try {
      SpringApplication.run( DaemonMain.class, args );
    } catch ( Exception e ) {
      // logging the full exception stack trace for user to see root cause deep in stack trace
      LOG.error( MESSAGES_LOADER.get( STARTING_DAEMON_ERROR ), e );
      // rethrow the exception to ensure that the application exits with a non-zero status code
      throw e;
    }
  }

  /**
   * Instance of the RequestServerEndpoint
   *
   * @return RequestServerEndpoint
   */
  @Bean
  public RequestServerEndpoint requestServerEndpoint() {
    return new RequestServerEndpoint();
  }

  /**
   * Server Endpoint Exporter
   * <p>
   * Spring object that loads up all beans with the Endpoint interface.  In this case it will pick up the
   * RequestServerEndpoint bean.
   *
   * @return ServerEndpointExporter
   */
  @Bean
  public ServerEndpointExporter endpointExporter() {
    return new ServerEndpointExporter();
  }

  @Bean
  public SpringBootConfigurator springBootConfigurator() {
    return new SpringBootConfigurator();
  }
}
