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

import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.core.env.Environment;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.security.authentication.AuthenticationManager;
import org.springframework.security.config.annotation.authentication.configuration.AuthenticationConfiguration;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.web.DefaultSecurityFilterChain;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.www.BasicAuthenticationFilter;
import org.springframework.test.util.ReflectionTestUtils;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;

@RunWith( MockitoJUnitRunner.class )
public class WebSecurityConfigTest {

  @Mock
  private AuthenticationConfiguration authConfiguration;

  @Mock
  private AuthenticationManager mockAuthenticationManager;

  @InjectMocks
  private WebSecurityConfig webSecurityConfig;

  private HttpSecurity httpSecurity;
  private DefaultSecurityFilterChain securityFilterChain;

  @Before
  public void setUp() {
    // Initialize the config with default values
    webSecurityConfig = new WebSecurityConfig();
  }

  // Helper methods for common setup patterns
  private void setupKerberosConfiguration( String keytabLocation, String principal ) {
    ReflectionTestUtils.setField( webSecurityConfig, "httpSecurityKeytabLocation", keytabLocation );
    ReflectionTestUtils.setField( webSecurityConfig, "httpSecurityPrincipal", principal );
  }

  private void setupKerberosEnabled() {
    setupKerberosConfiguration( "/path/to/keytab", "service@REALM.COM" );
  }

  private void setupKerberosDisabled() {
    setupKerberosConfiguration( null, null );
  }

  /**
   * Evaluates {@link KrbAuthenticationCondition} in isolation with the supplied
   * property values so tests are not coupled to reflection on a deleted method.
   */
  private boolean invokeConditionMatches( String keytab, String principal ) {
    ConditionContext ctx = mock( ConditionContext.class );
    Environment env = mock( Environment.class );
    when( ctx.getEnvironment() ).thenReturn( env );
    when( env.getProperty( "http.security.keytabLocation" ) ).thenReturn( keytab );
    when( env.getProperty( "http.security.principal" ) ).thenReturn( principal );
    return new KrbAuthenticationCondition().matches( ctx, mock( AnnotatedTypeMetadata.class ) );
  }

  private <T> void assertBeanCreation( String testDescription, java.util.function.Supplier<T> beanSupplier ) {
    T bean = beanSupplier.get();
    assertThat( testDescription + " should not be null", bean, is( notNullValue() ) );
  }

  // ── KrbAuthenticationCondition tests (replaces the removed isKerberosEnabled()) ──

  @Test
  public void testKrbCondition_bothPropertiesSet_returnsTrue() {
    assertTrue( invokeConditionMatches( "/path/to/keytab", "service@REALM.COM" ) );
  }

  @Test
  public void testKrbCondition_keytabLocationIsNull_returnsFalse() {
    assertFalse( invokeConditionMatches( null, "service@REALM.COM" ) );
  }

  @Test
  public void testKrbCondition_principalIsEmpty_returnsFalse() {
    assertFalse( invokeConditionMatches( "/path/to/keytab", "" ) );
  }

  @Test
  public void testKrbCondition_bothPropertiesAreNull_returnsFalse() {
    assertFalse( invokeConditionMatches( null, null ) );
  }

  @Test
  public void testKrbCondition_keytabIsEmpty_returnsFalse() {
    assertFalse( invokeConditionMatches( "", "service@REALM.COM" ) );
  }

  @Test
  public void testKerberosAuthenticationProviderCreation() {
    setupKerberosEnabled();
    assertBeanCreation( "KerberosAuthenticationProvider",
      () -> webSecurityConfig.kerberosAuthenticationProvider() );
  }

  @Test
  public void testKerberosServiceAuthenticationProviderCreation() {
    setupKerberosEnabled();
    assertBeanCreation( "KerberosServiceAuthenticationProvider",
      () -> webSecurityConfig.kerberosServiceAuthenticationProvider() );
  }

  @Test
  public void testDaemonUserDetailsServiceCreation() {
    assertBeanCreation( "DaemonUserDetailsService",
      () -> webSecurityConfig.daemonUserDetailsService() );
  }

  @Test
  public void testSpnegoEntryPointCreation() {
    assertBeanCreation( "SpnegoEntryPoint",
      () -> webSecurityConfig.spnegoEntryPoint() );
  }

  @Test
  public void testSunJaasKerberosTicketValidatorCreation() {
    setupKerberosEnabled();
    assertBeanCreation( "SunJaasKerberosTicketValidator",
      () -> webSecurityConfig.sunJaasKerberosTicketValidator() );
  }

  // ── krbAuthConfig() ──────────────────────────────────────────────────────

  /**
   * Verifies that {@link WebSecurityConfig#krbAuthConfig} adds the SPNEGO filter,
   * configures exception handling, and sets up authorisation rules.
   */
  @Test
  public void testKrbAuthConfig_configuresSpnegoFilterChain() throws Exception {
    setupKerberosEnabled();
    HttpSecurity http = mock( HttpSecurity.class, RETURNS_DEEP_STUBS );
    when( http.exceptionHandling( any() ) ).thenReturn( http );
    when( http.authorizeHttpRequests( any() ) ).thenReturn( http );
    when( http.addFilterBefore( any(), any() ) ).thenReturn( http );

    webSecurityConfig.krbAuthConfig( http, mockAuthenticationManager );

    verify( http ).exceptionHandling( any() );
    verify( http ).authorizeHttpRequests( any() );
    verify( http ).addFilterBefore( any(), eq( BasicAuthenticationFilter.class ) );
  }

  // ── defaultFilterChain() ─────────────────────────────────────────────────

  /**
   * Verifies that the default (permit-all) filter chain calls
   * {@code authorizeHttpRequests} and returns the built chain.
   */
  @Test
  public void testDefaultFilterChain_permitsAllRequests() throws Exception {
    HttpSecurity http = mock( HttpSecurity.class, RETURNS_DEEP_STUBS );
    SecurityFilterChain chain = mock( SecurityFilterChain.class );
    when( http.csrf( any() ) ).thenReturn( http );
    when( http.addFilterAfter( any(), any() ) ).thenReturn( http );
    when( http.authorizeHttpRequests( any() ) ).thenReturn( http );
    doReturn( chain ).when( http ).build();

    SecurityFilterChain result = webSecurityConfig.defaultFilterChain( http );

    assertThat( result, is( notNullValue() ) );
    verify( http ).csrf( any() ); // the cookie token, see DefaultFilterChainCsrfTest
    verify( http ).authorizeHttpRequests( any() );
    verify( http ).build();
  }

  // ── filterChain() ────────────────────────────────────────────────────────

  /**
   * Verifies that the Kerberos-secured filter chain restricts matching to
   * {@code /execution} and cancel, delegates to {@link WebSecurityConfig#krbAuthConfig},
   * and returns the built chain.
   */
  @Test
  public void testFilterChain_kerberosEnabled_buildsFilterChain() throws Exception {
    setupKerberosEnabled();
    HttpSecurity http = mock( HttpSecurity.class, RETURNS_DEEP_STUBS );
    SecurityFilterChain chain = mock( SecurityFilterChain.class );
    when( http.securityMatcher( any( String[].class ) ) ).thenReturn( http );
    when( http.exceptionHandling( any() ) ).thenReturn( http );
    when( http.authorizeHttpRequests( any() ) ).thenReturn( http );
    when( http.addFilterBefore( any(), any() ) ).thenReturn( http );
    doReturn( chain ).when( http ).build();

    SecurityFilterChain result = webSecurityConfig.filterChain( http );

    assertThat( result, is( notNullValue() ) );
    verify( http ).securityMatcher( "/execution", "/api/v1/request/*/cancel" );
    verify( http ).build();
  }
}
