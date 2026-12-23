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

import com.google.common.base.Strings;
import org.apache.hc.client5.http.auth.KerberosConfig;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.client5.http.auth.AuthChallenge;
import org.apache.hc.client5.http.auth.ChallengeType;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.client5.http.impl.auth.SPNegoScheme;
import org.apache.hc.client5.http.impl.auth.SPNegoSchemeFactory;

// Note: javax.security.auth.* imports are core Java JAAS APIs, not Jakarta EE
import javax.security.auth.Subject;
import javax.security.auth.kerberos.KerberosPrincipal;
import javax.security.auth.login.AppConfigurationEntry;
import javax.security.auth.login.Configuration;
import javax.security.auth.login.LoginContext;
import javax.security.auth.login.LoginException;

import jakarta.websocket.ClientEndpointConfig;
import jakarta.websocket.HandshakeResponse;

import java.net.URI;
import java.security.Principal;
import java.security.PrivilegedAction;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class SessionConfigurator extends ClientEndpointConfig.Configurator {
  private static final String NEGOTIATE = "NEGOTIATE";
  private static final String LOGIN_MODULE_NAME = "com.sun.security.auth.module.Krb5LoginModule";
  private static final String ERROR_MSG = "Error starting websocket session";

  private static final String USE_KEY_TAB_OPT = "useKeyTab";
  private static final String KEY_TAB_OPT = "keyTab";
  private static final String PRINCIPAL_OPT = "principal";
  private static final String STORE_KEY_OPT = "storeKey";
  private static final String USE_TICKET_CACHE_OPT = "useTicketCache";
  private static final String DO_NOT_PROMPT_OPT = "doNotPrompt";
  private static final String IS_INITIATOR_OPT = "isInitiator";
  private boolean withAuth = false;
  private String principal = null;
  private String keytab = null;
  private URI url;
  private LoginContext loginContext;

  public SessionConfigurator( URI url, String keytab, String principal ) {
    this.url = url;
    this.withAuth = !Strings.isNullOrEmpty( principal );
    this.principal = principal;
    this.keytab = keytab;
  }

  @Override
  public void beforeRequest( Map<String, List<String>> headers ) {
    if ( withAuth ) {
      Header authenticationHeader = getAuthenticationHeader( url );
      if ( authenticationHeader != null ) {
        headers
          .put( authenticationHeader.getName(), Collections.singletonList( authenticationHeader.getValue() ) );
      }
    }
  }

  @Override
  public void afterResponse( HandshakeResponse hr ) {
    try {
      if ( loginContext != null ) {
        loginContext.logout();
      }
    } catch ( LoginException e ) {
      e.printStackTrace();
      //work is done just ignore
    }
  }

  private Header getAuthenticationHeader( URI uri ) throws RuntimeException {
    try {
      ClientLoginConfig loginConfig =
        new ClientLoginConfig( this.keytab, this.principal );

      Subject serviceSubject = getServiceSubject( loginConfig );
      return Subject.doAs( serviceSubject, new PrivilegedAction<Header>() {
        public Header run() {
          // First try without stripping the port
          RuntimeException saveFirstException;
          try {
            return spnegoAuthenticate( false, uri );
          } catch ( Exception e ) {
            saveFirstException = new RuntimeException( e );
          }
          // if fails let's try stripping the port
          try {
            return spnegoAuthenticate( true, uri );
          } catch ( Exception e ) {
            //let's send the first exception
            throw saveFirstException;
          }
        }
      } );
    } catch ( RuntimeException e ) {
      throw e;
    } catch ( Exception e ) {
      throw new RuntimeException( ERROR_MSG, e );
    }
  }

  private Header spnegoAuthenticate( boolean stripPort, URI uri ) throws Exception {
    HttpClientContext httpClientContext = HttpClientContext.create();
    var kerberosConfigBuilder = KerberosConfig.custom();
    var kerberosConfig = kerberosConfigBuilder.setStripPort( stripPort ).build();

    SPNegoSchemeFactory spNegoSchemeFactory = new SPNegoSchemeFactory( kerberosConfig, null );

    // using create method for HttpClient 5.x
    SPNegoScheme spNegoScheme = (SPNegoScheme) spNegoSchemeFactory.create( httpClientContext );

    // Create AuthChallenge for HttpClient 5.x
    AuthChallenge authChallenge = new AuthChallenge( ChallengeType.TARGET, NEGOTIATE );
    spNegoScheme.processChallenge( authChallenge, httpClientContext );

    HttpGet httpGet = new HttpGet( "" );
    String authHeaderValue =
      spNegoScheme.generateAuthResponse( new HttpHost( uri.getHost(), uri.getPort() ), httpGet, httpClientContext );

    return new Header() {
      @Override
      public boolean isSensitive() {
        return true;
      }

      @Override
      public String getName() {
        return HttpHeaders.AUTHORIZATION;
      }

      @Override
      public String getValue() {
        return authHeaderValue;
      }
    };
  }

  private Subject getServiceSubject( ClientLoginConfig loginConfig ) throws Exception {
    Set<Principal> princ = new HashSet<>( 1 );
    princ.add( new KerberosPrincipal( this.principal ) );
    Subject sub = new Subject( false, princ, new HashSet<>(), new HashSet<>() );
    loginContext = new LoginContext( "", sub, null, loginConfig );
    loginContext.login();
    return loginContext.getSubject();
  }

  private static class ClientLoginConfig extends Configuration {
    private final String keyTabLocation;
    private final String userPrincipal;

    private ClientLoginConfig( String keyTabLocation, String userPrincipal ) {
      this.keyTabLocation = keyTabLocation;
      this.userPrincipal = userPrincipal;
    }

    public AppConfigurationEntry[] getAppConfigurationEntry( String name ) {
      Map<String, Object> options = new HashMap<>();
      if ( !Strings.isNullOrEmpty( this.keyTabLocation ) && !Strings.isNullOrEmpty( this.userPrincipal ) ) {
        options.put( USE_KEY_TAB_OPT, Boolean.TRUE.toString() );
        options.put( KEY_TAB_OPT, this.keyTabLocation );
        options.put( PRINCIPAL_OPT, this.userPrincipal );
        options.put( STORE_KEY_OPT, Boolean.TRUE.toString() );
      } else {
        options.put( USE_TICKET_CACHE_OPT, Boolean.TRUE.toString() );
      }

      options.put( DO_NOT_PROMPT_OPT, Boolean.TRUE.toString() );
      options.put( IS_INITIATOR_OPT, Boolean.TRUE.toString() );

      return new AppConfigurationEntry[] { new AppConfigurationEntry( LOGIN_MODULE_NAME,
        AppConfigurationEntry.LoginModuleControlFlag.REQUIRED, options ) };
    }
  }
}
