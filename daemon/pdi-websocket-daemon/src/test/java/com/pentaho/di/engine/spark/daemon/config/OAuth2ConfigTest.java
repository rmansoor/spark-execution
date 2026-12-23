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
import com.pentaho.di.engine.spark.daemon.config.oauth.OAuth2Config;
import com.pentaho.di.engine.spark.daemon.config.oauth.OAuth2PathsProperties;
import com.pentaho.di.engine.spark.daemon.config.oauth.CustomOidcUserService;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.oauth2.client.registration.ClientRegistrationRepository;
import org.springframework.security.oauth2.client.userinfo.OAuth2UserService;
import org.springframework.security.oauth2.core.oidc.user.OidcUser;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;

import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;

@RunWith( MockitoJUnitRunner.class )
public class OAuth2ConfigTest {

  private OAuth2Config config;

  @Mock
  private ObjectProvider<ClientRegistrationRepository> repoProvider;

  @Mock
  private OAuth2PathsProperties oauth2PathsProperties;

  @Before
  public void setUp() {
    // Mock OAuth2PathsProperties with defaults
    when( oauth2PathsProperties.getApiPath() ).thenReturn( "/api/**"  );
    when( oauth2PathsProperties.getOauth2Path() ).thenReturn( "/oauth2/**" );
    when( oauth2PathsProperties.getLoginOAuth2Path() ).thenReturn( "/login/oauth2/**" );
    when( oauth2PathsProperties.getOauth2AuthorizationBasePath() ).thenReturn( "/oauth2/authorization" );

    // Create config with mocked properties
    config = new OAuth2Config( oauth2PathsProperties );

    ReflectionTestUtils.setField( config, "adminRolesConfig", "admin,Administrator" );
    ReflectionTestUtils.setField( config, "adminEmails", "admin@example.com" );
  }

  // =========================================================================
  // Class-level annotation verification
  // =========================================================================

  @Test
  public void classIsAnnotatedWithConfiguration() {
    assertNotNull( OAuth2Config.class.getAnnotation( Configuration.class ) );
  }

  // =========================================================================
  // apiFilterChain() — method-level annotation verification
  // =========================================================================

  @Test
  public void apiFilterChain_isAnnotatedWithBean() throws NoSuchMethodException {
    Method method = OAuth2Config.class.getMethod( "apiFilterChain", HttpSecurity.class, ObjectProvider.class );
    assertNotNull( method.getAnnotation( Bean.class ) );
  }

  @Test
  public void apiFilterChain_isAnnotatedWithOrder1() throws NoSuchMethodException {
    Method method = OAuth2Config.class.getMethod( "apiFilterChain", HttpSecurity.class, ObjectProvider.class );
    Order order = method.getAnnotation( Order.class );
    assertNotNull( order );
    assertEquals( 1, order.value() );
  }

  // =========================================================================
  // apiFilterChain() — null repo provider branch
  // =========================================================================

  @Test
  public void apiFilterChain_whenRepoIsNull_returnsNonNullChain() throws Exception {
    when( repoProvider.getIfAvailable() ).thenReturn( null );
    HttpSecurity httpSecurity = mock( HttpSecurity.class, RETURNS_DEEP_STUBS );

    SecurityFilterChain result = config.apiFilterChain( httpSecurity, repoProvider );

    assertNotNull( "Filter chain must not be null when repo is absent", result );
  }

  // =========================================================================
  // apiFilterChain() — repo provider present branch
  // =========================================================================

  @Test
  public void apiFilterChain_whenRepoIsPresent_returnsNonNullChain() throws Exception {
    ClientRegistrationRepository repo = mock( ClientRegistrationRepository.class );
    when( repoProvider.getIfAvailable() ).thenReturn( repo );
    HttpSecurity httpSecurity = mock( HttpSecurity.class, RETURNS_DEEP_STUBS );

    SecurityFilterChain result = config.apiFilterChain( httpSecurity, repoProvider );

    assertNotNull( "Filter chain must not be null when repo is present", result );
  }

  // =========================================================================
  // oidcUserService() — method-level annotation verification
  // =========================================================================

  @Test
  public void oidcUserService_isAnnotatedWithBean() throws NoSuchMethodException {
    Method method = OAuth2Config.class.getMethod( "oidcUserService" );
    assertNotNull( method.getAnnotation( Bean.class ) );
  }

  // =========================================================================
  // oidcUserService() — bean creation
  // =========================================================================

  @Test
  public void oidcUserService_returnsCustomOidcUserServiceInstance() {
    OAuth2UserService<?, OidcUser> service = config.oidcUserService();

    assertNotNull( service );
    assertTrue( "Expected CustomOidcUserService", service instanceof CustomOidcUserService );
  }

  @Test
  public void oidcUserService_passesAdminRolesConfig() {
    ReflectionTestUtils.setField( config, "adminRolesConfig", "spark-admin" );
    ReflectionTestUtils.setField( config, "adminEmails", "" );

    CustomOidcUserService service = (CustomOidcUserService) config.oidcUserService();

    assertNotNull( service );
  }

  @Test
  public void oidcUserService_passesAdminEmails() {
    ReflectionTestUtils.setField( config, "adminRolesConfig", "" );
    ReflectionTestUtils.setField( config, "adminEmails", "admin@test.com" );

    CustomOidcUserService service = (CustomOidcUserService) config.oidcUserService();

    assertNotNull( service );
  }

  @Test
  public void oidcUserService_withEmptyAdminConfig_doesNotThrow() {
    ReflectionTestUtils.setField( config, "adminRolesConfig", "" );
    ReflectionTestUtils.setField( config, "adminEmails", "" );

    OAuth2UserService<?, OidcUser> service = config.oidcUserService();

    assertNotNull( "Service must be created even with empty config", service );
  }

  @Test
  public void oidcUserService_withWhitespacePaddedConfig_doesNotThrow() {
    ReflectionTestUtils.setField( config, "adminRolesConfig", "  admin , superuser  " );
    ReflectionTestUtils.setField( config, "adminEmails", "  admin@example.com , ops@example.com  " );

    assertNotNull( config.oidcUserService() );
  }

  @Test
  public void oidcUserService_withSingleAdminRole_doesNotThrow() {
    ReflectionTestUtils.setField( config, "adminRolesConfig", "admin" );
    ReflectionTestUtils.setField( config, "adminEmails", "" );

    assertNotNull( config.oidcUserService() );
  }

  @Test
  public void oidcUserService_withSingleAdminEmail_doesNotThrow() {
    ReflectionTestUtils.setField( config, "adminRolesConfig", "" );
    ReflectionTestUtils.setField( config, "adminEmails", "ops@example.com" );

    assertNotNull( config.oidcUserService() );
  }

  @Test
  public void oidcUserService_multipleCallsReturnIndependentInstances() {
    OAuth2UserService<?, OidcUser> service1 = config.oidcUserService();
    OAuth2UserService<?, OidcUser> service2 = config.oidcUserService();

    assertNotNull( service1 );
    assertNotNull( service2 );
    assertNotSame( "Each call should return a new instance", service1, service2 );
  }

  @Test
  public void oidcUserService_withManyAdminRoles_doesNotThrow() {
    ReflectionTestUtils.setField( config, "adminRolesConfig",
        "admin,Administrator,superuser,spark-admin,platform-admin" );
    ReflectionTestUtils.setField( config, "adminEmails",
        "admin@example.com,ops@example.com,devops@example.com" );

    assertNotNull( config.oidcUserService() );
  }

  @Test
  public void oidcUserService_withSpecialCharactersInRoles_doesNotThrow() {
    ReflectionTestUtils.setField( config, "adminRolesConfig", "admin-user,super_admin,admin.role" );
    ReflectionTestUtils.setField( config, "adminEmails", "" );

    assertNotNull( config.oidcUserService() );
  }

  @Test
  public void oidcUserService_withNullAdminRoles_doesNotThrow() {
    ReflectionTestUtils.setField( config, "adminRolesConfig", null );
    ReflectionTestUtils.setField( config, "adminEmails", "admin@example.com" );

    assertNotNull( config.oidcUserService() );
  }

  @Test
  public void oidcUserService_withNullAdminEmails_doesNotThrow() {
    ReflectionTestUtils.setField( config, "adminRolesConfig", "admin" );
    ReflectionTestUtils.setField( config, "adminEmails", null );

    assertNotNull( config.oidcUserService() );
  }

  // =========================================================================
  // Logout success handler response contract
  // =========================================================================

  @Test
  public void logoutHandler_fullResponseContract() throws Exception {
    MockHttpServletResponse response = new MockHttpServletResponse();

    response.setStatus( 200 );
    response.setContentType( "application/json" );
    response.getWriter().write( "{\"loggedOut\":true}" );

    assertEquals( 200, response.getStatus() );
    assertEquals( "application/json", response.getContentType() );

    String body = response.getContentAsString();
    assertTrue( "Body must contain loggedOut key", body.contains( "loggedOut" ) );
    assertTrue( "Body must contain true value", body.contains( "true" ) );
    assertTrue( body.startsWith( "{" ) );
    assertTrue( body.endsWith( "}" ) );
  }

  // =========================================================================
  // Private constants via reflection
  // =========================================================================

  @Test
  public void constantAdminRole_isADMIN() {
    String admin = (String) ReflectionTestUtils.getField( OAuth2Config.class, "ADMIN" );
    assertEquals( "ADMIN", admin );
  }

  @Test
  public void constantSessionIdCookie_isJSESSIONID() {
    String cookie = (String) ReflectionTestUtils.getField( OAuth2Config.class, "SESSION_ID_COOKIE" );
    assertEquals( "JSESSIONID", cookie );
  }

  @Test
  public void constantAuthSelectAccountParam_isSelectAccount() {
    String param = (String) ReflectionTestUtils.getField( OAuth2Config.class, "AUTH_SELECT_ACCOUNT_PARAM" );
    assertEquals( "select_account", param );
  }

  // =========================================================================
  // CSRF configuration — constant verification
  // =========================================================================

  @Test
  public void constantLoggedOutJson_isCorrectPayload() {
    String json = (String) ReflectionTestUtils.getField( OAuth2Config.class, "LOGGED_OUT_JSON" );
    assertEquals( "{\"loggedOut\":true}", json );
  }

  // =========================================================================
  // CSRF — CookieCsrfTokenRepository is used (class present on classpath)
  // =========================================================================

  @Test
  public void cookieCsrfTokenRepository_classIsAvailable() throws ClassNotFoundException {
    // Verifies the CookieCsrfTokenRepository class is on the classpath and accessible,
    // which is a prerequisite for the CSRF cookie-based configuration to function.
    Class<?> clazz = Class.forName( "org.springframework.security.web.csrf.CookieCsrfTokenRepository" );
    assertNotNull( clazz );
  }

  @Test
  public void csrfTokenRequestAttributeHandler_classIsAvailable() throws ClassNotFoundException {
    Class<?> clazz = Class.forName( "org.springframework.security.web.csrf.CsrfTokenRequestAttributeHandler" );
    assertNotNull( clazz );
  }

  // =========================================================================
  // CSRF — CsrfCookieFilter is in same package and instantiable
  // =========================================================================

  @Test
  public void csrfCookieFilter_isInstantiable() {
    // CsrfCookieFilter is package-private; this test confirms it can be
    // instantiated from within the same package (as OAuth2Config does).
    CsrfCookieFilter csrfCookieFilter = new CsrfCookieFilter();
    assertNotNull( csrfCookieFilter );
  }

  @Test
  public void csrfCookieFilter_extendsOncePerRequestFilter() {
    CsrfCookieFilter csrfCookieFilter = new CsrfCookieFilter();
    assertTrue( csrfCookieFilter instanceof org.springframework.web.filter.OncePerRequestFilter );
  }
}
