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

package com.pentaho.di.engine.spark.trans.websocket;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.exception.KettleException;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@RunWith( MockitoJUnitRunner.class )
public class SessionConfiguratorTest {
  private SessionConfigurator sessionConfigurator;
  @Mock private Map<String, List<String>> headers;

  @Test
  public void testNoAuthentication() throws URISyntaxException {
    sessionConfigurator = new SessionConfigurator( new URI( "ws://test:8080/execute" ), null, null );

    sessionConfigurator.beforeRequest( headers );
    verify( headers, times( 0 ) ).put( any(), any() );
  }

  @Test
  public void testPrincipal() throws URISyntaxException, RuntimeException {
    sessionConfigurator = new SessionConfigurator( new URI( "ws://test:8080/execute" ), null, "testPrincipal" );

    assertThrows( RuntimeException.class, () -> sessionConfigurator.beforeRequest( headers ) );
  }

  @Test
  public void testPrincipalKeytab() throws URISyntaxException, RuntimeException {
    sessionConfigurator =
      new SessionConfigurator( new URI( "ws://test:8080/execute" ), "filepath.keytab", "testPrincipal" );

    assertThrows( RuntimeException.class, () -> sessionConfigurator.beforeRequest( headers ) );
  }

  @Test
  public void testDaemonNoAuthentication() throws KettleException {
    assertThrows( KettleException.class, () -> new DaemonMessagesClientEndpoint( "host", 8080, true, null ) );
  }

  @Test
  public void testDaemonWithAuthentication() throws KettleException {
    System.getProperties().setProperty( "KETTLE_AEL_PDI_DAEMON_PRINCIPAL", "principal" );
    System.getProperties().setProperty( "KETTLE_AEL_PDI_DAEMON_KEYTAB", "filepath.keytab" );

    assertThrows( KettleException.class, () -> new DaemonMessagesClientEndpoint( "host", 8080, true, null ) );
  }
}

