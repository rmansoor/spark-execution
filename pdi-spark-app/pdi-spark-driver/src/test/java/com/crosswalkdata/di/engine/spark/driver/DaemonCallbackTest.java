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

package com.crosswalkdata.di.engine.spark.driver;

import jakarta.websocket.ClientEndpointConfig;
import jakarta.websocket.WebSocketContainer;
import org.glassfish.tyrus.client.ClientManager;
import org.glassfish.tyrus.client.ClientProperties;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;

public class DaemonCallbackTest {
  @Rule
  public TemporaryFolder tmp = new TemporaryFolder();

  /** A CA certificate in PEM, made with the JDK's keytool. */
  private Path caPem() throws Exception {
    File dir = tmp.newFolder();
    String keytool = System.getProperty( "java.home" ) + "/bin/keytool";
    File store = new File( dir, "ca.p12" );
    File pem = new File( dir, "ca.pem" );
    run( keytool, "-genkeypair", "-alias", "ca", "-keyalg", "EC", "-dname", "CN=pdi-daemon-ca", "-ext", "bc:c",
      "-validity", "2", "-keystore", store.getPath(), "-storetype", "PKCS12", "-storepass", "changeit" );
    run( keytool, "-exportcert", "-rfc", "-alias", "ca", "-keystore", store.getPath(), "-storepass", "changeit",
      "-file", pem.getPath() );
    return pem.toPath();
  }

  private static void run( String... cmd ) throws Exception {
    Process p = new ProcessBuilder( cmd ).redirectErrorStream( true ).start();
    String out = new String( p.getInputStream().readAllBytes() );
    assertEquals( out, 0, p.waitFor() );
  }

  @Test
  public void theTokenGoesInItsOwnHeaderAfterTheBaseHeaders() {
    List<String> calls = new ArrayList<>();
    ClientEndpointConfig.Configurator base = new ClientEndpointConfig.Configurator() {
      @Override public void beforeRequest( Map<String, List<String>> headers ) {
        calls.add( "base" );
        headers.put( "Authorization", List.of( "Negotiate abc" ) );
      }
    };
    Map<String, List<String>> headers = new HashMap<>();
    DaemonCallback.withToken( base, " the-token " ).beforeRequest( headers );
    assertEquals( List.of( "base" ), calls );
    assertEquals( List.of( "the-token" ), headers.get( "X-PDI-Driver-Token" ) );
    assertEquals( "a Kerberos header stays", List.of( "Negotiate abc" ), headers.get( "Authorization" ) );
  }

  @Test
  public void withoutATokenTheHandshakeIsUnchanged() {
    ClientEndpointConfig.Configurator base = new ClientEndpointConfig.Configurator();
    assertSame( base, DaemonCallback.withToken( base, null ) );
    assertSame( base, DaemonCallback.withToken( base, " " ) );
  }

  @Test
  public void aWssDaemonWithACaIsTrustedThroughThatCaOnly() throws Exception {
    Path pem = caPem();
    assertNotNull( DaemonCallback.trusting( pem ) );
    ClientManager tyrus = ClientManager.createClient();
    DaemonCallback.configure( tyrus, URI.create( "wss://10.151.130.7:53000/execution" ),
      Map.of( "PDI_DAEMON_CA", pem.toString() )::get );
    assertNotNull( tyrus.getProperties().get( ClientProperties.SSL_ENGINE_CONFIGURATOR ) );
  }

  @Test
  public void plainWsOrNoCaLeavesTheContainerAlone() throws Exception {
    ClientManager tyrus = ClientManager.createClient();
    DaemonCallback.configure( tyrus, URI.create( "ws://127.0.0.1:53000/execution" ),
      Map.of( "PDI_DAEMON_CA", "/nowhere.pem" )::get );
    DaemonCallback.configure( tyrus, URI.create( "wss://daemon:53000/execution" ), Map.<String, String>of()::get );
    assertNull( tyrus.getProperties().get( ClientProperties.SSL_ENGINE_CONFIGURATOR ) );
  }

  @Test
  public void aFileWithoutACertificateIsAnError() throws Exception {
    Path empty = Files.writeString( tmp.newFile( "empty.pem" ).toPath(), "" );
    try {
      DaemonCallback.trusting( empty );
      fail( "no certificate" );
    } catch ( GeneralSecurityException e ) {
      assertNotNull( e.getMessage() );
    }
  }

  @Test( expected = IllegalStateException.class )
  public void aWssCaNeedsTheTyrusClient() throws Exception {
    DaemonCallback.configure( mock( WebSocketContainer.class ), URI.create( "wss://daemon:53000/execution" ),
      Map.of( "PDI_DAEMON_CA", caPem().toString() )::get );
  }
}
