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

import com.pentaho.di.engine.spark.daemon.config.oauth.CsrfCookieFilter;
import org.springframework.security.web.csrf.CookieCsrfTokenRepository;
import org.springframework.security.web.csrf.CsrfTokenRequestAttributeHandler;
import org.pentaho.di.i18n.BaseMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.security.servlet.SecurityAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.core.io.FileSystemResource;
import org.springframework.security.authentication.AuthenticationManager;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.kerberos.authentication.KerberosAuthenticationProvider;
import org.springframework.security.kerberos.authentication.KerberosServiceAuthenticationProvider;
import org.springframework.security.kerberos.authentication.sun.SunJaasKerberosClient;
import org.springframework.security.kerberos.authentication.sun.SunJaasKerberosTicketValidator;
import org.springframework.security.kerberos.web.authentication.SpnegoAuthenticationProcessingFilter;
import org.springframework.security.kerberos.web.authentication.SpnegoEntryPoint;
import org.springframework.security.web.authentication.www.BasicAuthenticationFilter;
import org.springframework.security.web.SecurityFilterChain;

import jakarta.servlet.DispatcherType;

@Configuration
@EnableWebSecurity
@EnableAutoConfiguration( exclude = SecurityAutoConfiguration.class )
public class WebSecurityConfig {

  private static final Class<?> PKG = WebSecurityConfig.class;
  private static final Logger LOG = LoggerFactory.getLogger( WebSecurityConfig.class );
  private static final String ERROR_PAGE = "/401";
  private static final String EXECUTION_KEY = "/execution";

  // Message keys
  private static final String CONFIGURING_SECURITY_FILTER_CHAIN = "WebSecurityConfig.ConfiguringSecurityFilterChain";
  private static final String KERBEROS_ENABLED_WITH_KEYTAB = "WebSecurityConfig.KerberosEnabledWithKeytab";
  private static final String SECURITY_CONFIG_COMPLETED = "WebSecurityConfig.SecurityConfigCompleted";
  private static final String SETTING_UP_KERBEROS_PROVIDER = "WebSecurityConfig.SettingUpKerberosProvider";
  private static final String KERBEROS_DEBUG_MODE_ENABLED = "WebSecurityConfig.KerberosDebugModeEnabled";

  @Value( "${http.security.keytabLocation:#{null}}" )
  private String httpSecurityKeytabLocation;
  @Value( "${http.security.principal:#{null}}" )
  private String httpSecurityPrincipal;
  @Value( "${http.security.debug:false}" )
  private boolean httpSecurityDebug;
  /** The web UI's cancel endpoint; the same property as the OAuth2 chain's cancel rule ({@code OAuth2PathsProperties}). */
  @Value( "${oauth2.paths.api-requests-cancel-path:/api/v1/request/*/cancel}" )
  private String cancelPath = "/api/v1/request/*/cancel";



  /**
   * Defines the Kerberos-secured Spring Security filter chain with priority {@code @Order(2)}.
   * <p>
   * This filter chain applies to the {@code /execution} endpoint (submit) and to the web UI's cancel endpoint, so
   * both need the same sign-in. It is only active when {@link KrbAuthenticationCondition} is satisfied (i.e.,
   * Kerberos authentication is configured via keytab and principal properties).
   * </p>
   * <p>
   * It delegates to {@link #krbAuthConfig(HttpSecurity, AuthenticationManager)} to set up
   * SPNEGO/Kerberos authentication, including the entry point and authentication filter.
   * </p>
   *
   * @param http the {@link HttpSecurity} to configure
   * @return the configured {@link SecurityFilterChain}
   * @throws Exception if an error occurs during configuration
   */
  @Bean
  @Order( 2 )
  @Conditional( KrbAuthenticationCondition.class )
  public SecurityFilterChain filterChain( HttpSecurity http ) throws Exception {
    LOG.atInfo().log( BaseMessages.getString( PKG, CONFIGURING_SECURITY_FILTER_CHAIN ) );
    LOG.atInfo().log( BaseMessages.getString( PKG, KERBEROS_ENABLED_WITH_KEYTAB, httpSecurityKeytabLocation ) );
    kerberosChain( http, createKerberosAuthenticationManager(), spnegoEntryPoint() );
    LOG.atInfo().log( BaseMessages.getString( PKG, SECURITY_CONFIG_COMPLETED ) );
    return http.build();
  }

  /**
   * The Kerberos chain covers submit ({@code /execution}) and cancel: cancelling a run needs the same sign-in as
   * starting one. Without OAuth2 the OAuth2 chain (Order 1) does not match {@code /api/**}, so without this cancel
   * fell through to the open fallback chain and was more open than submit. With OAuth2 configured, the OAuth2 chain
   * takes {@code /api/**} first and its ADMIN rule for cancel applies.
   */
  // protected access for testing
  protected void kerberosChain( HttpSecurity http, AuthenticationManager authenticationManager,
                                SpnegoEntryPoint entryPoint ) throws Exception {
    http.securityMatcher( EXECUTION_KEY, cancelPath )
      // the cancel POST carries the XSRF-TOKEN cookie's value, as in the other chains
      .csrf( csrf -> csrf
        .csrfTokenRepository( CookieCsrfTokenRepository.withHttpOnlyFalse() )
        .csrfTokenRequestHandler( new CsrfTokenRequestAttributeHandler() ) )
      .addFilterAfter( new CsrfCookieFilter(), BasicAuthenticationFilter.class );
    krbAuthConfig( http, authenticationManager, entryPoint );
  }

  /**
   * Defines the default (fallback) Spring Security filter chain with the lowest priority ({@code @Order(3)}).
   * <p>
   * This is the last chain evaluated by Spring Security. It acts as a safety net for
   * requests that don't match the more specific chains (Order 1 and Order 2).
   * The matcher {@code /**} matches ALL requests, so it will always handle unmatched traffic.
   * </p>
   * 
   * <h3>Processing Order Recap</h3>
   * <pre>
   *   1. OAuth2 (Order 1)       → Matches /api/**, /oauth2/**, /login/**
   *   2. Kerberos (Order 2)     → Matches /execution and cancel (conditional)
   *   3. Fallback (Order 3)     → Matches /** (catches everything else)
   * </pre>
   *
   * @param http the {@link HttpSecurity} to configure
   * @return the configured {@link SecurityFilterChain}
   * @throws Exception if an error occurs during configuration
   */
  @Bean
  @Order( 3 )
  public SecurityFilterChain defaultFilterChain( HttpSecurity http ) throws Exception {
    // Same CSRF handling as the OAuth2 chain: the token is in the XSRF-TOKEN cookie, which the web UI (and any other
    // client) sends back as X-XSRF-TOKEN on a POST. With Spring's default (a token in the HTTP session that nothing
    // shows), every POST was refused with 403 when no OAuth2 provider is configured, cancel included.
    http.csrf( csrf -> csrf
        .csrfTokenRepository( CookieCsrfTokenRepository.withHttpOnlyFalse() )
        .csrfTokenRequestHandler( new CsrfTokenRequestAttributeHandler() ) )
      .addFilterAfter( new CsrfCookieFilter(), BasicAuthenticationFilter.class )
      .authorizeHttpRequests( requests -> requests.anyRequest().permitAll() );
    return http.build();
  }

  // protected access for testing
  protected void krbAuthConfig( HttpSecurity http, AuthenticationManager authenticationManager ) throws Exception {
    krbAuthConfig( http, authenticationManager, spnegoEntryPoint() );
  }

  private void krbAuthConfig( HttpSecurity http, AuthenticationManager authenticationManager,
                              SpnegoEntryPoint entryPoint ) throws Exception {
    SpnegoAuthenticationProcessingFilter filter = new SpnegoAuthenticationProcessingFilter();
    filter.setAuthenticationManager( authenticationManager );
    http
      .exceptionHandling( handling -> handling
        .authenticationEntryPoint( entryPoint ) )
      .authorizeHttpRequests( requests -> requests
        .dispatcherTypeMatchers( DispatcherType.FORWARD ).permitAll()
        .requestMatchers( ERROR_PAGE ).permitAll()
        .anyRequest().authenticated() )
      .addFilterBefore( filter, BasicAuthenticationFilter.class );
  }

  @Bean
  @Conditional( KrbAuthenticationCondition.class )
  public KerberosAuthenticationProvider kerberosAuthenticationProvider() {
    LOG.atInfo().log( BaseMessages.getString( PKG, SETTING_UP_KERBEROS_PROVIDER ) );
    LOG.atDebug().log( BaseMessages.getString( PKG, KERBEROS_DEBUG_MODE_ENABLED, httpSecurityDebug ) );
    KerberosAuthenticationProvider provider = new KerberosAuthenticationProvider();
    SunJaasKerberosClient client = new SunJaasKerberosClient();
    client.setDebug( true );
    provider.setKerberosClient( client );
    provider.setUserDetailsService( daemonUserDetailsService() );
    return provider;
  }

  @Bean
  @Conditional( KrbAuthenticationCondition.class )
  public SpnegoEntryPoint spnegoEntryPoint() {
    //No authentication fallback so Let's return 401 error page
    return new SpnegoEntryPoint( ERROR_PAGE );
  }

  @Bean
  @Conditional( KrbAuthenticationCondition.class )
  public KerberosServiceAuthenticationProvider kerberosServiceAuthenticationProvider() {
    KerberosServiceAuthenticationProvider provider =
      new KerberosServiceAuthenticationProvider();
    provider.setTicketValidator( sunJaasKerberosTicketValidator() );
    provider.setUserDetailsService( daemonUserDetailsService() );
    return provider;
  }

  @Bean
  @Conditional( KrbAuthenticationCondition.class )
  public SunJaasKerberosTicketValidator sunJaasKerberosTicketValidator() {
    SunJaasKerberosTicketValidator ticketValidator =
      new SunJaasKerberosTicketValidator();
    ticketValidator.setServicePrincipal( httpSecurityPrincipal );
    ticketValidator.setKeyTabLocation( new FileSystemResource( httpSecurityKeytabLocation ) );
    ticketValidator.setDebug( true );
    return ticketValidator;
  }

  @Bean
  @Conditional( KrbAuthenticationCondition.class )
  public DaemonUserDetailsService daemonUserDetailsService() {
    return new DaemonUserDetailsService();
  }

  private AuthenticationManager createKerberosAuthenticationManager() {
    return new org.springframework.security.authentication.ProviderManager(
      kerberosAuthenticationProvider(),
      kerberosServiceAuthenticationProvider()
    );
  }
}
