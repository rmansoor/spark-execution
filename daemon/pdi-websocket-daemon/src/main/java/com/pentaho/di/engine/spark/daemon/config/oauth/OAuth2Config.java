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

import org.apache.http.HttpStatus;
import org.pentaho.di.i18n.BaseMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.web.authentication.www.BasicAuthenticationFilter;
import org.springframework.security.web.csrf.CookieCsrfTokenRepository;
import org.springframework.security.web.csrf.CsrfTokenRequestAttributeHandler;
import org.springframework.security.oauth2.client.oidc.userinfo.OidcUserRequest;
import org.springframework.security.oauth2.client.registration.ClientRegistrationRepository;
import org.springframework.security.oauth2.client.userinfo.OAuth2UserService;
import org.springframework.security.oauth2.client.web.DefaultOAuth2AuthorizationRequestResolver;
import org.springframework.security.oauth2.client.web.OAuth2AuthorizationRequestCustomizers;
import org.springframework.security.oauth2.core.oidc.user.OidcUser;
import org.springframework.security.web.SecurityFilterChain;
import static org.springframework.http.MediaType.APPLICATION_JSON_VALUE;

/**
 * Spring Security configuration for OAuth 2.0 / OIDC authentication.
 *
 * <p>Registers a single {@link SecurityFilterChain} at {@code @Order(1)} that guards
 * the {@code /api/**}, {@code /oauth2/**}, and {@code /login/oauth2/**} URL spaces.
 * When no {@link ClientRegistrationRepository} bean is present in the application
 * context (i.e. OAuth2 providers have not been configured), the chain instead locks
 * down only the OAuth2 callback paths and denies all requests to them, so that
 * unauthenticated traffic can still reach the remaining endpoints.
 *
 * <h3>Key behaviors</h3>
 * <ul>
 *   <li><b>CSRF</b> – {@link CookieCsrfTokenRepository} writes the token into an
 *       {@code XSRF-TOKEN} cookie (readable by JavaScript) on every response, and
 *       { @link CsrfTokenRequestAttributeHandler } ensures the token is eagerly
 *       generated for SPA clients. Protection is disabled only for OAuth2 callback
 *       endpoints ({@code /oauth2/**}, {@code /login/oauth2/**}). The UI must read the
 *       cookie and send it back as an {@code X-XSRF-TOKEN} request header on every
 *       state-changing call (POST/PUT/DELETE).</li>
 *   <li><b>PKCE</b> – the authorization request resolver enforces Proof Key for Code
 *       Exchange on every login flow.</li>
 *   <li><b>Prompt</b> – {@code select_account} is appended to every authorization
 *       request so users can choose an identity even when a session already exists.</li>
 *   <li><b>Role mapping</b> – {@link CustomOidcUserService} maps configurable roles and
 *       e-mail addresses to {@code CustomOidcUserService#ROLE_ADMIN} at token exchange time.</li>
 *   <li><b>Logout</b> – {@code POST /api/v1/auth/logout} invalidates the HTTP session,
 *       clears authentication, deletes the {@code JSESSIONID} cookie, and returns
 *       {@code {"loggedOut":true}} with HTTP 200.</li>
 * </ul>
 *
 * <p>Admin-role and admin-email lists are injected via
 * {@code oauth2.role-mapping.admin-roles} and {@code oauth2.role-mapping.admin-emails}
 * application properties (comma-separated values).
 */
@Configuration
public class OAuth2Config {

  private static final Class<?> PKG = OAuth2Config.class;
  private static final Logger LOG = LoggerFactory.getLogger( OAuth2Config.class );

  private static final String CONFIGURING_SECURITY_FILTER_CHAIN = "Oauth2SecurityConfig.ConfiguringOAuth2SecurityFilterChain";
  private static final String OAUTH_PROVIDERS_NOT_CONFIGURED = "Oauth2SecurityConfig.OAuth2ProvidersNotConfigured";
  private static final String OAUTH_CONFIGURATION_COMPLETED = "Oauth2SecurityConfig.OAuth2ConfigCompleted";

  /**
   * Spring Security role name for admin access control (without "ROLE_" prefix).
   * This is used with {@code hasRole(ADMIN)} which Spring Security automatically converts to "ROLE_ADMIN".
   * Corresponds to {@code CustomOidcUserService#ROLE_ADMIN} which is the actual authority string "ROLE_ADMIN".
   * Users are granted this role by {@link CustomOidcUserService} when their OAuth2 claims match configured admin roles or emails.
   */
  private static final String ADMIN = "ADMIN";
  private static final String SESSION_ID_COOKIE = "JSESSIONID";
  private static final String AUTH_SELECT_ACCOUNT_PARAM = "select_account";
  private static final String LOGGED_OUT_JSON = "{\"loggedOut\":true}";
  private static final String PROMPT = "prompt";

  @Value( "${oauth2.role-mapping.admin-roles:}" )
  private String adminRolesConfig;

  @Value( "${oauth2.role-mapping.admin-emails:}" )
  private String adminEmails;

  private final OAuth2PathsProperties oauth2PathsProperties;

  public OAuth2Config( OAuth2PathsProperties oauth2PathsProperties ) {
    this.oauth2PathsProperties = oauth2PathsProperties;
  }


  /**
   * Builds the primary {@link SecurityFilterChain} for OAuth2 / API traffic.
   *
   * <h4>No-provider path ({@code repo == null})</h4>
   * <p>When no {@link ClientRegistrationRepository} has been registered, a minimal
   * filter chain is returned that matches only {@code /oauth2/**} and
   * {@code /login/oauth2/**} and denies every request. This prevents accidental
   * exposure while keeping other filter chains (e.g. Kerberos, permit-all) intact.
   *
   * <h4>Provider-configured path</h4>
   * <p>Constructs a full OAuth2 Login chain with:
   * <ul>
   *   <li>Security matcher: {@code /api/**}, {@code /oauth2/**}, {@code /login/oauth2/**}</li>
   *   <li>CSRF protection enabled; disabled only for OAuth2 callback endpoints
   *       ({@code /oauth2/**}, {@code /login/oauth2/**}) that use token-based auth</li>
   *   <li>Fine-grained authorization rules:
   *     <ul>
   *       <li>{@code /api/v1/auth/providers} – public</li>
   *       <li>{@code /api/v1/auth/logout} – authenticated users only</li>
   *       <li>{@code /api/v1/requests/*&#47;cancel} – {@code ADMIN} role required</li>
   *       <li>All other {@code /api/**} – public</li>
   *       <li>Everything else – authenticated</li>
   *     </ul>
   *   </li>
   *   <li>PKCE + {@code prompt=select_account} on the authorization endpoint</li>
   *   <li>Custom OIDC user service via {@link #oidcUserService()}</li>
   *   <li>JSON logout success handler at {@code /api/v1/auth/logout}</li>
   * </ul>
   *
   * @param httpSecurity the {@link HttpSecurity} builder provided by Spring Security
   * @param repoProvider optional provider of the {@link ClientRegistrationRepository};
   *                     resolved via {@link ObjectProvider#getIfAvailable()}
   * @return the configured {@link SecurityFilterChain}
   * @throws Exception if the security configuration cannot be applied
   */
  @Bean
  @Order( 1 )
  public SecurityFilterChain apiFilterChain( HttpSecurity httpSecurity,
                                            ObjectProvider<ClientRegistrationRepository> repoProvider ) throws Exception {

    ClientRegistrationRepository repo = repoProvider.getIfAvailable();
    if ( repo == null ) {
      LOG.atInfo().log( BaseMessages.getString( PKG, OAUTH_PROVIDERS_NOT_CONFIGURED ) );
      return httpSecurity
        .securityMatcher( oauth2PathsProperties.getOauth2Path(), oauth2PathsProperties.getLoginOAuth2Path() )
        .authorizeHttpRequests( auth -> auth.anyRequest().denyAll() )
        .build();
    }

    LOG.atInfo().log( BaseMessages.getString( PKG, CONFIGURING_SECURITY_FILTER_CHAIN ) );

    DefaultOAuth2AuthorizationRequestResolver requestResolver =
            new DefaultOAuth2AuthorizationRequestResolver( repo, oauth2PathsProperties.getOauth2AuthorizationBasePath() );
    requestResolver.setAuthorizationRequestCustomizer( auth -> {
      OAuth2AuthorizationRequestCustomizers.withPkce().accept( auth );
      auth.additionalParameters( params -> params.put( PROMPT, AUTH_SELECT_ACCOUNT_PARAM ) );
    } );


    httpSecurity
      .securityMatcher( oauth2PathsProperties.getApiPath(), oauth2PathsProperties.getOauth2Path(), oauth2PathsProperties.getLoginOAuth2Path() )
      .csrf( csrf -> csrf
              .csrfTokenRepository( CookieCsrfTokenRepository.withHttpOnlyFalse() )
              .csrfTokenRequestHandler( new CsrfTokenRequestAttributeHandler() )
              .ignoringRequestMatchers( oauth2PathsProperties.getOauth2Path(), oauth2PathsProperties.getLoginOAuth2Path() ) )
      .addFilterAfter( new CsrfCookieFilter(), BasicAuthenticationFilter.class )
      .authorizeHttpRequests( auth -> auth
         .requestMatchers( oauth2PathsProperties.getApiAuthProvidersPath() ).permitAll()
         .requestMatchers( oauth2PathsProperties.getApiAuthLogoutPath() ).authenticated()

          // Admin role required: Spring Security's hasRole("ADMIN") checks for "ROLE_ADMIN" authority
          // This authority is granted by CustomOidcUserService during OAuth2 token exchange
         .requestMatchers( oauth2PathsProperties.getApiRequestsCancelPath() ).hasRole( ADMIN )
         .requestMatchers( oauth2PathsProperties.getApiPath() ).permitAll()
         .anyRequest().authenticated() )
         .oauth2Login( oauth -> oauth
             .authorizationEndpoint( auth -> auth
             .authorizationRequestResolver( requestResolver ) )
             .userInfoEndpoint( userInfo -> userInfo
             .oidcUserService( oidcUserService() ) )
             .defaultSuccessUrl( oauth2PathsProperties.getLoginSuccessUrl(), true ) )
         .logout( logout -> logout
             .logoutUrl( oauth2PathsProperties.getApiAuthLogoutPath() )
             .logoutSuccessHandler( ( request, response, authentication ) -> {
               response.setStatus( HttpStatus.SC_OK );
               response.setContentType( APPLICATION_JSON_VALUE );
               response.getWriter().write( LOGGED_OUT_JSON );
             } )
             .invalidateHttpSession( true )
             .clearAuthentication( true )
             .deleteCookies( SESSION_ID_COOKIE ) );

    LOG.atInfo().log( BaseMessages.getString( PKG, OAUTH_CONFIGURATION_COMPLETED ) );

    return httpSecurity.build();
  }

  /**
   * Creates the {@link OAuth2UserService} responsible for loading and enriching the
   * OIDC user after a successful token exchange.
   *
   * <p>Delegates to {@link CustomOidcUserService}, which inspects the token claims for
   * roles matching {@code oauth2.role-mapping.admin-roles} and e-mail addresses
   * matching {@code oauth2.role-mapping.admin-emails}, granting {@code ROLE_ADMIN}
   * when either condition is satisfied.
   *
   * @return a new {@link CustomOidcUserService} instance initialized with the current
   *         admin-role and admin-email configuration
   */
  @Bean
  public OAuth2UserService<OidcUserRequest, OidcUser> oidcUserService() {
    return new CustomOidcUserService( adminRolesConfig, adminEmails );
  }
}
