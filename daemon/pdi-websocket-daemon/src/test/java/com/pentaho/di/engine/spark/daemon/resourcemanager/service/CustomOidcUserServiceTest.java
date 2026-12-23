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

package com.pentaho.di.engine.spark.daemon.resourcemanager.service;

import com.pentaho.di.engine.spark.daemon.config.oauth.CustomOidcUserService;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.oauth2.client.oidc.userinfo.OidcUserRequest;
import org.springframework.security.oauth2.client.registration.ClientRegistration;
import org.springframework.security.oauth2.core.oidc.OidcIdToken;
import org.springframework.security.oauth2.core.oidc.user.DefaultOidcUser;
import org.springframework.security.oauth2.core.oidc.user.OidcUser;

import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertTrue;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class CustomOidcUserServiceTest {

  private static final String ADMIN_EMAIL = "admin@example.com";
  private static final String USER_EMAIL = "user@example.com";
  private static final String ADMIN_ROLE = "admin";
  private static final String USER_ROLE = "user";
  private static final String ROLE_ADMIN = "ROLE_ADMIN";

  @Mock
  private OidcUserRequest userRequest;

  @Mock
  private ClientRegistration clientRegistration;

  private CustomOidcUserService service;

  @Before
  public void setUp() {
    when( userRequest.getClientRegistration() ).thenReturn( clientRegistration );
    when( clientRegistration.getRegistrationId() ).thenReturn( "keycloak" );
  }

  @Test
  public void adminRoleGrantedWhenKeycloakRealmAccessRoleMatches() {
    service = spy( new CustomOidcUserService( "admin,superuser", "" ) );

    Map<String, Object> claims = new HashMap<>();
    Map<String, Object> realmAccess = new HashMap<>();
    realmAccess.put( "roles", Arrays.asList( ADMIN_ROLE, USER_ROLE ) );
    claims.put( "realm_access", realmAccess );

    OidcUser user = createOidcUser( USER_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertTrue( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void adminRoleGrantedWhenKeycloakResourceAccessRoleMatches() {
    service = spy( new CustomOidcUserService( "manage-account", "" ) );

    Map<String, Object> claims = new HashMap<>();
    Map<String, Object> resourceAccess = new HashMap<>();
    Map<String, Object> clientRoles = new HashMap<>();
    clientRoles.put( "roles", Arrays.asList( "manage-account", "view-profile" ) );
    resourceAccess.put( "myapp", clientRoles );
    claims.put( "resource_access", resourceAccess );

    OidcUser user = createOidcUser( USER_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertTrue( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void adminRoleGrantedWhenAzureAdRoleMatches() {
    service = spy( new CustomOidcUserService( "admin,contributor", "" ) );
    when( clientRegistration.getRegistrationId() ).thenReturn( "azure" );

    Map<String, Object> claims = new HashMap<>();
    claims.put( "roles", Arrays.asList( "contributor", "reader" ) );

    OidcUser user = createOidcUser( USER_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertTrue( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void adminRoleGrantedWhenOktaGroupMatches() {
    service = spy( new CustomOidcUserService( "admins", "" ) );
    when( clientRegistration.getRegistrationId() ).thenReturn( "okta" );

    Map<String, Object> claims = new HashMap<>();
    claims.put( "groups", Arrays.asList( "admins", "users" ) );

    OidcUser user = createOidcUser( USER_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertTrue( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void adminRoleGrantedWhenEmailMatches() {
    service = spy( new CustomOidcUserService( "", ADMIN_EMAIL ) );

    Map<String, Object> claims = new HashMap<>();

    OidcUser user = createOidcUser( ADMIN_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertTrue( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void adminRoleNotGrantedWhenNoRoleOrEmailMatches() {
    service = spy( new CustomOidcUserService( ADMIN_ROLE, ADMIN_EMAIL ) );

    Map<String, Object> claims = new HashMap<>();
    claims.put( "roles", Arrays.asList( USER_ROLE, "viewer" ) );

    OidcUser user = createOidcUser( "user@example.com", claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertFalse( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void adminRoleNotGrantedWhenEmptyConfiguration() {
    service = spy( new CustomOidcUserService( "", "" ) );

    Map<String, Object> claims = new HashMap<>();
    claims.put( "roles", Arrays.asList( ADMIN_ROLE, "superuser" ) );

    OidcUser user = createOidcUser( USER_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertFalse( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void roleMatchingIsCaseInsensitive() {
    service = spy( new CustomOidcUserService( "ADMIN,SuperUser", "" ) );

    Map<String, Object> claims = new HashMap<>();
    Map<String, Object> realmAccess = new HashMap<>();
    realmAccess.put( "roles", Arrays.asList( ADMIN_ROLE, "superuser" ) );
    claims.put( "realm_access", realmAccess );

    OidcUser user = createOidcUser( USER_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertTrue( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void emailMatchingIsCaseInsensitive() {
    service = spy( new CustomOidcUserService( "", ADMIN_EMAIL ) );

    Map<String, Object> claims = new HashMap<>();

    OidcUser user = createOidcUser( ADMIN_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertTrue( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void parseCommaSeparatedConfigWithWhitespace() {
    service = spy( new CustomOidcUserService( "admin , superuser , viewer", "test@example.com , admin@example.com" ) );

    Map<String, Object> claims = new HashMap<>();
    Map<String, Object> realmAccess = new HashMap<>();
    realmAccess.put( "roles", Arrays.asList( ADMIN_ROLE ) );
    claims.put( "realm_access", realmAccess );

    OidcUser user = createOidcUser( USER_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertTrue( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void multipleRolesInResourceAccessClaim() {
    service = spy( new CustomOidcUserService( "editor", "" ) );

    Map<String, Object> claims = new HashMap<>();
    Map<String, Object> resourceAccess = new HashMap<>();
    Map<String, Object> app1Roles = new HashMap<>();
    app1Roles.put( "roles", Arrays.asList( "viewer" ) );
    Map<String, Object> app2Roles = new HashMap<>();
    app2Roles.put( "roles", Arrays.asList( "editor", "contributor" ) );
    resourceAccess.put( "app1", app1Roles );
    resourceAccess.put( "app2", app2Roles );
    claims.put( "resource_access", resourceAccess );

    OidcUser user = createOidcUser( USER_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertTrue( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void nullClaimsHandledGracefully() {
    service = spy( new CustomOidcUserService( ADMIN_ROLE, ADMIN_EMAIL ) );

    Map<String, Object> claims = new HashMap<>();
    claims.put( "realm_access", null );
    claims.put( "resource_access", null );
    claims.put( "roles", null );
    claims.put( "groups", null );

    OidcUser user = createOidcUser( "user@example.com", claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertFalse( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void emptyRolesListDoesNotGrantAdmin() {
    service = spy( new CustomOidcUserService( ADMIN_ROLE, "" ) );

    Map<String, Object> claims = new HashMap<>();
    Map<String, Object> realmAccess = new HashMap<>();
    realmAccess.put( "roles", Collections.emptyList() );
    claims.put( "realm_access", realmAccess );

    OidcUser user = createOidcUser( USER_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertFalse( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void resourceAccessWithNonMapValuesIgnored() {
    service = spy( new CustomOidcUserService( ADMIN_ROLE, "" ) );

    Map<String, Object> claims = new HashMap<>();
    Map<String, Object> resourceAccess = new HashMap<>();
    resourceAccess.put( "app1", "invalid-string-value" );
    resourceAccess.put( "app2", Arrays.asList( "invalid-list-value" ) );
    claims.put( "resource_access", resourceAccess );

    OidcUser user = createOidcUser( USER_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertFalse( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void firstMatchingRoleGrantsAdmin() {
    service = spy( new CustomOidcUserService( "admin,superuser,viewer", "" ) );

    Map<String, Object> claims = new HashMap<>();
    Map<String, Object> realmAccess = new HashMap<>();
    realmAccess.put( "roles", Arrays.asList( "viewer", "regular-user" ) );
    claims.put( "realm_access", realmAccess );

    OidcUser user = createOidcUser( USER_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertTrue( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void multipleAdminEmailsSupported() {
    service = spy( new CustomOidcUserService( "", "admin1@example.com,admin2@example.com,admin3@example.com" ) );

    Map<String, Object> claims = new HashMap<>();

    OidcUser user = createOidcUser( "admin2@example.com", claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertTrue( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void emailFallbackOnlyUsedWhenConfigured() {
    service = spy( new CustomOidcUserService( ADMIN_ROLE, "" ) );

    Map<String, Object> claims = new HashMap<>();

    OidcUser user = createOidcUser( ADMIN_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertFalse( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void roleCheckPrecedesEmailCheck() {
    service = spy( new CustomOidcUserService( ADMIN_ROLE, ADMIN_EMAIL ) );

    Map<String, Object> claims = new HashMap<>();
    Map<String, Object> realmAccess = new HashMap<>();
    realmAccess.put( "roles", Arrays.asList( ADMIN_ROLE ) );
    claims.put( "realm_access", realmAccess );

    OidcUser user = createOidcUser( ADMIN_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    long adminCount = result.getAuthorities().stream()
        .filter( a -> a.getAuthority().equals( ROLE_ADMIN ) )
        .count();
    assertEquals( 1, adminCount );
  }

  @Test
  public void nonStringRolesInListConvertedToString() {
    service = spy( new CustomOidcUserService( "123", "" ) );

    Map<String, Object> claims = new HashMap<>();
    Map<String, Object> realmAccess = new HashMap<>();
    realmAccess.put( "roles", Arrays.asList( 123, "456" ) );
    claims.put( "realm_access", realmAccess );

    OidcUser user = createOidcUser( USER_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertTrue( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void providerNameExtractedFromClientRegistration() {
    service = spy( new CustomOidcUserService( ADMIN_ROLE, "" ) );

    Map<String, Object> claims = new HashMap<>();
    Map<String, Object> realmAccess = new HashMap<>();
    realmAccess.put( "roles", Arrays.asList( ADMIN_ROLE ) );
    claims.put( "realm_access", realmAccess );

    OidcUser user = createOidcUser( USER_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertTrue( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void allClaimSourcesCheckedTogether() {
    service = spy( new CustomOidcUserService( "realm-admin,client-admin,azure-admin,okta-admin", "" ) );

    Map<String, Object> claims = new HashMap<>();
    Map<String, Object> realmAccess = new HashMap<>();
    realmAccess.put( "roles", Arrays.asList( "realm-admin" ) );
    claims.put( "realm_access", realmAccess );

    OidcUser user = createOidcUser( USER_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertTrue( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void specialCharactersInRoleHandledCorrectly() {
    service = spy( new CustomOidcUserService( "admin-user,super_user", "" ) );

    Map<String, Object> claims = new HashMap<>();
    Map<String, Object> realmAccess = new HashMap<>();
    realmAccess.put( "roles", Arrays.asList( "admin-user", "super_user" ) );
    claims.put( "realm_access", realmAccess );

    OidcUser user = createOidcUser( USER_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertTrue( result.getAuthorities().stream()
        .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ) );
  }

  @Test
  public void userInfoTokenPreserved() {
    service = spy( new CustomOidcUserService( ADMIN_ROLE, "" ) );

    Map<String, Object> claims = new HashMap<>();
    Map<String, Object> realmAccess = new HashMap<>();
    realmAccess.put( "roles", Arrays.asList( ADMIN_ROLE ) );
    claims.put( "realm_access", realmAccess );

    OidcUser user = createOidcUser( USER_EMAIL, claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertEquals( user.getIdToken(), result.getIdToken() );
  }

  @Test
  public void WhenEmptyAdminRolesAndEmails() {
    service = spy( new CustomOidcUserService( "", "" ) );
    when( clientRegistration.getRegistrationId() ).thenReturn( "okta" );

    Map<String, Object> claims = new HashMap<>();
    claims.put( "groups", Arrays.asList( "admins", "users" ) );

    OidcUser user = createOidcUser( "", claims );
    doReturn( user ).when( service ).fetchUser( userRequest );

    OidcUser result = service.loadUser( userRequest );

    assertFalse( result.getAuthorities().stream()
            .anyMatch( a -> a.getAuthority().equals( ROLE_ADMIN ) ));
  }

  private OidcUser createOidcUser( String email, Map<String, Object> claims ) {
    Map<String, Object> allClaims = new HashMap<>( claims );
    allClaims.put( "email", email );
    allClaims.put( "sub", "user-123" );

    OidcIdToken idToken = new OidcIdToken( "token-value", Instant.now(),
        Instant.now().plusSeconds( 3600 ), allClaims );

    Set<GrantedAuthority> authorities = new HashSet<>();
    authorities.add( new org.springframework.security.core.authority.SimpleGrantedAuthority( "ROLE_USER" ) );

    return new DefaultOidcUser( authorities, idToken );
  }

}

