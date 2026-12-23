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

import com.pentaho.di.engine.spark.daemon.config.oauth.CustomOidcUserService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.client.registration.ClientRegistrationRepository;
import org.springframework.security.oauth2.client.registration.InMemoryClientRegistrationRepository;
import org.springframework.security.oauth2.core.oidc.user.OidcUser;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * REST controller exposing authentication-related endpoints under {@code /api/v1/auth}.
 *
 * <p>Provides two read-only endpoints:
 * <ul>
 *   <li>{@code GET /api/v1/auth/providers} – lists configured OAuth 2.0 / OIDC providers.</li>
 *   <li>{@code GET /api/v1/auth/me} – returns identity information for the currently
 *       authenticated user.</li>
 * </ul>
 *
 * <p>The controller is intentionally stateless; all provider metadata is derived at
 * request time from the optionally injected {@link ClientRegistrationRepository}.
 */
@RestController
@RequestMapping( "/api/v1/auth" )
public class AuthV1Endpoint {

  private static final Logger LOG = LoggerFactory.getLogger( AuthV1Endpoint.class );

  private static final String HTTP = "http";
  private static final String REGISTRATION_ID = "registrationId";
  private static final String AUTHENTICATED = "authenticated";
  private static final String PROVIDERS = "providers";
  private static final String OAUTH_ENABLED = "oauthEnabled";
  private static final String EMAIL = "email";
  private static final String ADMIN = "admin";
  private static final String NAME = "name";

  /**
   * Optional OAuth 2.0 client registration repository. When {@code null}, OAuth is
   * considered disabled and {@code GET /providers} returns {@code oauthEnabled: false}.
   */
  @Autowired( required = false )
  private ClientRegistrationRepository clientRegistrationRepository;

  /**
   * Returns the list of configured OAuth 2.0 / OIDC login providers together with a
   * flag indicating whether OAuth is enabled at all.
   *
   * <p>Only registrations stored in an {@link InMemoryClientRegistrationRepository} are
   * enumerated. For each registration the following rules apply to the display name:
   * <ol>
   *   <li>If {@code clientName} is set and does <em>not</em> start with {@code "http"},
   *       it is used as-is.</li>
   *   <li>Otherwise (Spring defaults {@code clientName} to the issuer URI, or the value
   *       is {@code null}), the {@code registrationId} is capitalized and used instead.</li>
   * </ol>
   *
   * @return {@code 200 OK} with a body of the form:
   * <pre>{@code
   * {
   *   "oauthEnabled": true,
   *   "providers": [
   *     { "registrationId": "google", "name": "Google" }
   *   ]
   * }
   * }</pre>
   */
  @GetMapping( "/providers" )
  public ResponseEntity<Map<String, Object>> providers() {
    List<Map<String, String>> providers = new ArrayList<>();
    boolean oauthEnabled = clientRegistrationRepository != null;
    if ( clientRegistrationRepository instanceof InMemoryClientRegistrationRepository repo ) {
      repo.forEach( reg -> {
        String name = reg.getClientName();
        // Spring defaults clientName to the issuer URI when not explicitly set — use registrationId instead
        if ( name == null || name.startsWith( HTTP ) ) {
          name = reg.getRegistrationId().substring( 0, 1 ).toUpperCase()
                  + reg.getRegistrationId().substring( 1 );
        }
        LOG.atDebug().log( "Configured OAuth provider: {}", name );
        providers.add( Map.of(
                REGISTRATION_ID, reg.getRegistrationId(),
                NAME, name
        ) );
      } );
    }
    return ResponseEntity.ok( Map.of( OAUTH_ENABLED, oauthEnabled, PROVIDERS, providers ) );
  }

  /**
   * Returns identity information for the currently authenticated OIDC user.
   *
   * <p>Spring Security injects the resolved {@link OidcUser} from the security context.
   * If the request is unauthenticated (no valid session / token), {@code user} will be
   * {@code null} and the endpoint responds with {@code authenticated: false}.
   *
   * <p>A user is considered an administrator if their granted authorities include
   * {@code CustomOidcUserService#ROLE_ADMIN}.
   *
   * @param user the OIDC principal resolved by Spring Security, or {@code null} for
   *             unauthenticated requests.
   * @return {@code 200 OK} with a body of the form:
   * <pre>{@code
   * // authenticated
   * { "authenticated": true,  "email": "user@example.com", "admin": false }
   *
   * // unauthenticated
   * { "authenticated": false, "email": "",                 "admin": false }
   * }</pre>
   */
  @GetMapping( "/me" )
  public ResponseEntity<Map<String, Object>> me(
          @AuthenticationPrincipal OidcUser user ) {
    if ( user == null ) {
      return ResponseEntity.ok( Map.of( AUTHENTICATED, false, EMAIL, "", ADMIN, false ) );
    }

    String email = user.getEmail() != null ? user.getEmail() : "";
    boolean isAdmin = user.getAuthorities().stream()
            .anyMatch( a -> CustomOidcUserService.ROLE_ADMIN.equals( a.getAuthority() ) );
    LOG.atDebug().log( "Authenticated user: {}, email: {}, admin: {}", user.getName(), email, isAdmin );
    return ResponseEntity.ok( Map.of(
            AUTHENTICATED, true,
            EMAIL, email,
            ADMIN, isAdmin ) );
  }
}
