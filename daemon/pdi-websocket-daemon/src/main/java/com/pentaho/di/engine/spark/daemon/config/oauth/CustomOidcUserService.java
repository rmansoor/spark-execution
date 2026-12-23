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

package com.pentaho.di.engine.spark.daemon.config.oauth;

import com.pentaho.di.engine.spark.daemon.rest.v1.controller.AuthV1Endpoint;
import org.apache.commons.lang3.StringUtils;
import org.pentaho.di.i18n.BaseMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.client.oidc.userinfo.OidcUserRequest;
import org.springframework.security.oauth2.client.oidc.userinfo.OidcUserService;
import org.springframework.security.oauth2.core.OAuth2AuthenticationException;
import org.springframework.security.oauth2.core.oidc.user.DefaultOidcUser;
import org.springframework.security.oauth2.core.oidc.user.OidcUser;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class CustomOidcUserService extends OidcUserService {

  private static final Logger LOG = LoggerFactory.getLogger( CustomOidcUserService.class );
  private static final Class<?> PKG = CustomOidcUserService.class;

  private static final String INVALID_OIDC_USER = "Oauth2SecurityConfig.InvalidOidcUser";
  private static final String FAILED_TO_LOAD_OIDC_USER = "Oauth2SecurityConfig.FailedToLoadOidcUser";

  /**
   * Public constant for the admin role authority name.
   * Used across multiple components (e.g., {@link AuthV1Endpoint})
   * to identify users with administrative privileges.
   */
  public static final String ROLE_ADMIN = "ROLE_ADMIN";
  private static final String ROLES = "roles";
  private static final String REALM_ACCESS_CLAIM = "realm_access";
  private static final String RESOURCE_ACCESS_CLAIM = "resource_access";
  private static final String GROUPS_CLAIM = "groups";
  private static final String ADMIN_EMAILS = "admin_emails";
  private static final String ADMIN_ROLES = "admin_roles";

  private final Set<String> adminRoles;
  private final Set<String> adminEmails;

  /**
   * Constructs a {@code CustomOidcUserService} with the given admin role and email configurations.
   *
   * @param adminRolesConfig  a comma-separated string of role names that should be granted admin access
   * @param adminEmailsConfig a comma-separated string of email addresses that should be granted admin access
   */
  public CustomOidcUserService( String adminRolesConfig, String adminEmailsConfig ) {
    this.adminRoles = parseCommaSeparated( adminRolesConfig, ADMIN_ROLES );
    this.adminEmails = parseCommaSeparated( adminEmailsConfig, ADMIN_EMAILS );
  }

  /**
   * Loads the {@link OidcUser} from the given {@link OidcUserRequest} and enriches it with
   * admin authorities if the user matches any configured admin role or email.
   *
   * <p>Delegates to the parent {@link OidcUserService#loadUser(OidcUserRequest)} and then
   * conditionally appends {@code ROLE_ADMIN} to the user's granted authorities.</p>
   *
   * @param userRequest the OIDC user request containing client registration and token information
   * @return an {@link OidcUser} with resolved authorities, potentially including {@code ROLE_ADMIN}
   * @throws OAuth2AuthenticationException if an error occurs while loading the user
   */
  @Override
  public OidcUser loadUser( OidcUserRequest userRequest ) throws OAuth2AuthenticationException {
    OidcUser user = fetchUser( userRequest );

    if ( user == null || userRequest.getClientRegistration() == null ) {
      LOG.atError().log( BaseMessages.getString( PKG, INVALID_OIDC_USER ) );
      throw new OAuth2AuthenticationException( BaseMessages.getString( PKG, FAILED_TO_LOAD_OIDC_USER ) );
    }

    String provider = userRequest.getClientRegistration().getRegistrationId();
    String email = user.getEmail() != null ? user.getEmail() : "";

    LOG.atDebug().log( "Processing OAuth2 login for provider: {}, user: {}", provider, email );

    Set<GrantedAuthority> authorities = new HashSet<>( user.getAuthorities() );
    if ( isAdmin( user, email ) ) {
      authorities.add( new SimpleGrantedAuthority( ROLE_ADMIN ) );
      LOG.atDebug().log( "Admin role granted to {} via role/email mapping", email );
    }

    return new DefaultOidcUser( authorities, user.getIdToken(), user.getUserInfo() );
  }

  /**
   * Fetches the {@link OidcUser} from the parent {@link OidcUserService}.
   * Package-private to allow test mocking.
   */
  public OidcUser fetchUser( OidcUserRequest userRequest ) {
    return super.loadUser( userRequest );
  }

  /**
   * Determines whether the given {@link OidcUser} should be granted admin access.
   *
   * <p>Admin access is granted if any of the following conditions are met:</p>
   * <ol>
   *   <li>The user has a role in {@code realm_access.roles} (Keycloak realm-level roles) that
   *       matches a configured admin role.</li>
   *   <li>The user has a role in {@code resource_access.*.roles} (Keycloak client-level roles)
   *       that matches a configured admin role.</li>
   *   <li>The user has a role in the {@code roles} claim (Azure AD / generic providers)
   *       that matches a configured admin role.</li>
   *   <li>The user has a group in the {@code groups} claim (Okta / generic providers)
   *       that matches a configured admin role.</li>
   *   <li>The user's email address matches one of the configured admin emails (fallback).</li>
   * </ol>
   *
   * @param user  the authenticated OIDC user whose claims are inspected
   * @param email the user's email address extracted from the OIDC token
   * @return {@code true} if admin access should be granted; {@code false} otherwise
   */
  private boolean isAdmin( OidcUser user, String email ) {
    List<String> foundRoles = new ArrayList<>();

    // 1. Keycloak: realm_access.roles
    Map<String, Object> realmAccess = user.getClaim( REALM_ACCESS_CLAIM );
    if ( realmAccess != null ) {
      collectListClaim( realmAccess.get( ROLES ), foundRoles );
    }

    // 2. Keycloak: resource_access.*.roles (client-level roles)
    Map<String, Object> resourceAccess = user.getClaim( RESOURCE_ACCESS_CLAIM );
    if ( resourceAccess != null ) {
      resourceAccess.values().stream()
          .filter( Map.class ::isInstance )
          .map( v -> ( (Map<?, ?>) v ).get( ROLES ) )
          .forEach( roles -> collectListClaim( roles, foundRoles ) );
    }

    // 3. Azure AD / generic: "roles" claim
    collectListClaim( user.getClaim( ROLES ), foundRoles );

    // 4. Okta / generic: "groups" claim
    collectListClaim( user.getClaim( GROUPS_CLAIM ), foundRoles );

    // Match: any found role in the configured admin-roles list
    if ( foundRoles.stream().map( String::toLowerCase ).anyMatch( adminRoles::contains ) ) {
      return true;
    }

    // 5. Fallback: email-based mapping
    if ( !adminEmails.isEmpty() && !email.isEmpty() ) {
      return adminEmails.contains( email.toLowerCase() );
    }
    return false;
  }

  private void collectListClaim( Object claim, List<String> target ) {
    if ( claim instanceof List<?> list ) {
      list.forEach( v -> target.add( String.valueOf( v ) ) );
    }
  }

  private static Set<String> parseCommaSeparated( String value, String type ) {

    if ( StringUtils.isBlank( value ) ) {
      LOG.atDebug().log( "No {} configured for admin access", type );
      return Set.of();
    }
    LOG.atDebug().log( "Configured admin {}: {}", type, value );
    return Arrays.stream( value.split( "," ) )
            .map( String::trim )
            .filter( s -> !s.isBlank() )
            .map( String::toLowerCase )
            .collect( Collectors.toCollection( HashSet::new ) );
  }
}
