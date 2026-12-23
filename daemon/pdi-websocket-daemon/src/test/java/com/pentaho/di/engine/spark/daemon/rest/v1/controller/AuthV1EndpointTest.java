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

package com.pentaho.di.engine.spark.daemon.rest.v1.controller;

import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.junit.MockitoJUnitRunner;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.client.registration.ClientRegistration;
import org.springframework.security.oauth2.client.registration.ClientRegistrationRepository;
import org.springframework.security.oauth2.client.registration.InMemoryClientRegistrationRepository;
import org.springframework.security.oauth2.core.AuthorizationGrantType;
import org.springframework.security.oauth2.core.oidc.user.OidcUser;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class AuthV1EndpointTest {

  private AuthV1Endpoint authV1Endpoint;

  @Before
  public void setUp() {
    authV1Endpoint = new AuthV1Endpoint();
  }

  // ── helpers ──────────────────────────────────────────────────────────────

  private void setRepository( ClientRegistrationRepository repo ) {
    ReflectionTestUtils.setField( authV1Endpoint, "clientRegistrationRepository", repo );
  }

  /**
   * Builds a minimal {@link ClientRegistration} sufficient for
   * {@link InMemoryClientRegistrationRepository} construction.
   */
  private ClientRegistration buildRegistration( String registrationId, String clientName ) {
    return ClientRegistration.withRegistrationId( registrationId )
      .clientId( "client-id" )
      .authorizationGrantType( AuthorizationGrantType.AUTHORIZATION_CODE )
      .redirectUri( "{baseUrl}/login/oauth2/code/{registrationId}" )
      .authorizationUri( "https://example.com/auth" )
      .tokenUri( "https://example.com/token" )
      .clientName( clientName )
      .build();
  }

  // ── providers() ──────────────────────────────────────────────────────────

  /**
   * When no {@link ClientRegistrationRepository} bean is wired,
   * oauthEnabled must be false and the provider list must be empty.
   */
  @Test
  public void providers_nullRepository_returnsOauthDisabledAndEmptyProviders() {
    // clientRegistrationRepository field left as null (not injected)
    ResponseEntity<Map<String, Object>> response = authV1Endpoint.providers();

    assertEquals( HttpStatus.OK, response.getStatusCode() );
    Map<String, Object> body = response.getBody();
    assertNotNull( body );
    assertFalse( (Boolean) body.get( "oauthEnabled" ) );
    assertTrue( ( (List<?>) body.get( "providers" ) ).isEmpty() );
  }

  /**
   * A non-{@link InMemoryClientRegistrationRepository} implementation must
   * set oauthEnabled to true but yield no provider entries (the instanceof
   * branch is skipped).
   */
  @Test
  public void providers_nonInMemoryRepository_returnsOauthEnabledAndEmptyProviders() {
    setRepository( mock( ClientRegistrationRepository.class ) );

    ResponseEntity<Map<String, Object>> response = authV1Endpoint.providers();

    Map<String, Object> body = response.getBody();
    assertNotNull( body );
    assertTrue( (Boolean) body.get( "oauthEnabled" ) );
    assertTrue( ( (List<?>) body.get( "providers" ) ).isEmpty() );
  }

  /**
   * When clientName is a proper (non-http) string, that name is used as-is.
   */
  @Test
  public void providers_inMemoryRepository_usesClientName_whenProperName() {
    setRepository( new InMemoryClientRegistrationRepository(
      buildRegistration( "google", "Google" ) ) );

    ResponseEntity<Map<String, Object>> response = authV1Endpoint.providers();

    @SuppressWarnings( "unchecked" )
    List<Map<String, String>> providers =
      (List<Map<String, String>>) response.getBody().get( "providers" );
    assertEquals( 1, providers.size() );
    assertEquals( "google", providers.get( 0 ).get( "registrationId" ) );
    assertEquals( "Google", providers.get( 0 ).get( "name" ) );
    assertTrue( (Boolean) response.getBody().get( "oauthEnabled" ) );
  }

  /**
   * When clientName starts with "http" (e.g. an issuer URI), the
   * registrationId must be capitalised and used as the display name.
   */
  @Test
  public void providers_inMemoryRepository_capitalizesRegistrationId_whenClientNameStartsWithHttp() {
    setRepository( new InMemoryClientRegistrationRepository(
      buildRegistration( "github", "https://token.actions.githubusercontent.com" ) ) );

    ResponseEntity<Map<String, Object>> response = authV1Endpoint.providers();

    @SuppressWarnings( "unchecked" )
    List<Map<String, String>> providers =
      (List<Map<String, String>>) response.getBody().get( "providers" );
    assertEquals( 1, providers.size() );
    assertEquals( "github", providers.get( 0 ).get( "registrationId" ) );
    assertEquals( "Github", providers.get( 0 ).get( "name" ) );
  }

  /**
   * When clientName is {@code null} (edge case), the registrationId must be
   * capitalised and used as the display name.
   * The InMemoryClientRegistrationRepository is mocked so that its forEach
   * consumer receives a ClientRegistration whose getClientName() returns null.
   */
  @Test
  public void providers_inMemoryRepository_capitalizesRegistrationId_whenClientNameIsNull() {
    InMemoryClientRegistrationRepository repo = mock( InMemoryClientRegistrationRepository.class );
    ClientRegistration mockReg = mock( ClientRegistration.class );
    when( mockReg.getClientName() ).thenReturn( null );
    when( mockReg.getRegistrationId() ).thenReturn( "okta" );
    doAnswer( invocation -> {
      Consumer<ClientRegistration> consumer = invocation.getArgument( 0 );
      consumer.accept( mockReg );
      return null;
    } ).when( repo ).forEach( any() );
    setRepository( repo );

    ResponseEntity<Map<String, Object>> response = authV1Endpoint.providers();

    @SuppressWarnings( "unchecked" )
    List<Map<String, String>> providers =
      (List<Map<String, String>>) response.getBody().get( "providers" );
    assertEquals( 1, providers.size() );
    assertEquals( "okta", providers.get( 0 ).get( "registrationId" ) );
    assertEquals( "Okta", providers.get( 0 ).get( "name" ) );
  }

  /**
   * All registrations in the repository must appear in the provider list.
   */
  @Test
  public void providers_inMemoryRepository_returnsAllProviders_withMultipleRegistrations() {
    setRepository( new InMemoryClientRegistrationRepository(
      buildRegistration( "google", "Google" ),
      buildRegistration( "github", "GitHub" ) ) );

    ResponseEntity<Map<String, Object>> response = authV1Endpoint.providers();

    @SuppressWarnings( "unchecked" )
    List<Map<String, String>> providers =
      (List<Map<String, String>>) response.getBody().get( "providers" );
    assertEquals( 2, providers.size() );
    assertTrue( (Boolean) response.getBody().get( "oauthEnabled" ) );
  }

  // ── me() ─────────────────────────────────────────────────────────────────

  /**
   * A null principal (unauthenticated request) must return the
   * "not-authenticated" payload.
   */
  @Test
  public void me_nullUser_returnsUnauthenticatedPayload() {
    ResponseEntity<Map<String, Object>> response = authV1Endpoint.me( null );

    assertEquals( HttpStatus.OK, response.getStatusCode() );
    Map<String, Object> body = response.getBody();
    assertNotNull( body );
    assertFalse( (Boolean) body.get( "authenticated" ) );
    assertEquals( "", body.get( "email" ) );
    assertFalse( (Boolean) body.get( "admin" ) );
  }

  /**
   * An authenticated user with ROLE_ADMIN must produce
   * authenticated=true, the correct email, and admin=true.
   */
  @Test
  public void me_authenticatedUser_withEmailAndAdminRole_returnsAdminTrue() {
    OidcUser user = mock( OidcUser.class );
    when( user.getEmail() ).thenReturn( "admin@example.com" );
    doReturn( List.of( new SimpleGrantedAuthority( "ROLE_ADMIN" ) ) )
      .when( user ).getAuthorities();

    ResponseEntity<Map<String, Object>> response = authV1Endpoint.me( user );

    assertEquals( HttpStatus.OK, response.getStatusCode() );
    Map<String, Object> body = response.getBody();
    assertTrue( (Boolean) body.get( "authenticated" ) );
    assertEquals( "admin@example.com", body.get( "email" ) );
    assertTrue( (Boolean) body.get( "admin" ) );
  }

  /**
   * A user with only ROLE_USER must produce admin=false.
   */
  @Test
  public void me_authenticatedUser_withEmailButNoAdminRole_returnsAdminFalse() {
    OidcUser user = mock( OidcUser.class );
    when( user.getEmail() ).thenReturn( "user@example.com" );
    doReturn( List.of( new SimpleGrantedAuthority( "ROLE_USER" ) ) )
      .when( user ).getAuthorities();

    ResponseEntity<Map<String, Object>> response = authV1Endpoint.me( user );

    Map<String, Object> body = response.getBody();
    assertTrue( (Boolean) body.get( "authenticated" ) );
    assertEquals( "user@example.com", body.get( "email" ) );
    assertFalse( (Boolean) body.get( "admin" ) );
  }

  /**
   * When getEmail() returns null the email field must be the empty string,
   * not null.
   */
  @Test
  public void me_authenticatedUser_withNullEmail_usesEmptyString() {
    OidcUser user = mock( OidcUser.class );
    when( user.getEmail() ).thenReturn( null );
    doReturn( Collections.emptyList() ).when( user ).getAuthorities();

    ResponseEntity<Map<String, Object>> response = authV1Endpoint.me( user );

    Map<String, Object> body = response.getBody();
    assertTrue( (Boolean) body.get( "authenticated" ) );
    assertEquals( "", body.get( "email" ) );
    assertFalse( (Boolean) body.get( "admin" ) );
  }

  /**
   * When a user holds multiple roles including ROLE_ADMIN, admin must be true.
   */
  @Test
  public void me_authenticatedUser_withMultipleRoles_oneIsAdmin_returnsAdminTrue() {
    OidcUser user = mock( OidcUser.class );
    when( user.getEmail() ).thenReturn( "power@example.com" );
    List<GrantedAuthority> authorities = List.of(
      new SimpleGrantedAuthority( "ROLE_USER" ),
      new SimpleGrantedAuthority( "ROLE_ADMIN" )
    );
    doReturn( authorities ).when( user ).getAuthorities();

    ResponseEntity<Map<String, Object>> response = authV1Endpoint.me( user );

    assertTrue( (Boolean) response.getBody().get( "admin" ) );
  }

  /**
   * An authenticated user with no authorities at all must produce admin=false.
   */
  @Test
  public void me_authenticatedUser_withNoAuthorities_returnsAdminFalse() {
    OidcUser user = mock( OidcUser.class );
    when( user.getEmail() ).thenReturn( "basic@example.com" );
    doReturn( Collections.emptyList() ).when( user ).getAuthorities();

    ResponseEntity<Map<String, Object>> response = authV1Endpoint.me( user );

    Map<String, Object> body = response.getBody();
    assertTrue( (Boolean) body.get( "authenticated" ) );
    assertFalse( (Boolean) body.get( "admin" ) );
  }
}
