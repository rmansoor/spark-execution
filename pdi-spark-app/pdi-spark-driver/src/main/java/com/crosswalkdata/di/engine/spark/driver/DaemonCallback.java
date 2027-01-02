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
import jakarta.websocket.HandshakeResponse;
import jakarta.websocket.WebSocketContainer;
import org.glassfish.tyrus.client.ClientManager;
import org.glassfish.tyrus.client.ClientProperties;
import org.glassfish.tyrus.client.SslEngineConfigurator;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * How the driver connects back to the daemon (S2): the driver token from {@value #TOKEN_ENV} goes in the handshake's
 * {@value #TOKEN_HEADER} header, and for a {@code wss://} daemon the driver trusts only the CA in the PEM file named
 * by {@value #CA_ENV}. The driver JVM's default trust store, which the runtime uses (Databricks), is left alone. Both
 * are off when the variables are not set.
 */
public final class DaemonCallback {
  static final String TOKEN_ENV = "PDI_DAEMON_TOKEN";
  static final String CA_ENV = "PDI_DAEMON_CA";
  static final String TOKEN_HEADER = "X-PDI-Driver-Token";

  private DaemonCallback() {
  }

  /** {@code base}'s handshake, plus the token header when {@code token} is set. */
  public static ClientEndpointConfig.Configurator withToken( ClientEndpointConfig.Configurator base, String token ) {
    if ( token == null || token.isBlank() ) {
      return base;
    }
    String value = token.trim();
    return new ClientEndpointConfig.Configurator() {
      @Override public void beforeRequest( Map<String, List<String>> headers ) {
        base.beforeRequest( headers );
        headers.put( TOKEN_HEADER, List.of( value ) );
      }

      @Override public void afterResponse( HandshakeResponse response ) {
        base.afterResponse( response );
      }
    };
  }

  /** Sets up {@code container} for {@code uri}: a wss daemon with a CA file is trusted through that CA only. */
  public static void configure( WebSocketContainer container, URI uri, Function<String, String> env )
    throws IOException, GeneralSecurityException {
    String ca = env.apply( CA_ENV );
    if ( ca == null || ca.isBlank() || !"wss".equalsIgnoreCase( uri.getScheme() ) ) {
      return;
    }
    if ( !( container instanceof ClientManager ) ) {
      throw new IllegalStateException( "a wss daemon with " + CA_ENV + " needs the Tyrus client, not "
        + container.getClass().getName() );
    }
    ( (ClientManager) container ).getProperties().put( ClientProperties.SSL_ENGINE_CONFIGURATOR,
      new SslEngineConfigurator( trusting( Path.of( ca.trim() ) ) ) );
  }

  /** A TLS context that trusts only the certificates in {@code pem} (one or more). */
  static SSLContext trusting( Path pem ) throws IOException, GeneralSecurityException {
    List<Certificate> certificates = new ArrayList<>();
    try ( InputStream in = Files.newInputStream( pem ) ) {
      certificates.addAll( CertificateFactory.getInstance( "X.509" ).generateCertificates( in ) );
    }
    if ( certificates.isEmpty() ) {
      throw new GeneralSecurityException( "no certificate in " + pem );
    }
    KeyStore store = KeyStore.getInstance( KeyStore.getDefaultType() );
    store.load( null, null );
    for ( int i = 0; i < certificates.size(); i++ ) {
      store.setCertificateEntry( "daemon-ca-" + i, certificates.get( i ) );
    }
    TrustManagerFactory trust = TrustManagerFactory.getInstance( TrustManagerFactory.getDefaultAlgorithm() );
    trust.init( store );
    SSLContext context = SSLContext.getInstance( "TLS" );
    context.init( null, trust.getTrustManagers(), null );
    return context;
  }
}
