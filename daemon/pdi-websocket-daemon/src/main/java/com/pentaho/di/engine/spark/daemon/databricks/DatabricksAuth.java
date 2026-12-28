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

package com.pentaho.di.engine.spark.daemon.databricks;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

/**
 * The bearer token for a profile's Jobs API calls. The secret is read from its reference each time a token is needed
 * (a rotated value is picked up) and is never logged: errors name the profile and the HTTP status only.
 */
public abstract class DatabricksAuth {

  /** {@code Authorization: Bearer ...} value. */
  public abstract String bearerToken() throws IOException;

  public static DatabricksAuth forProfile( DatabricksProfile profile, HttpClient http ) {
    return profile.getAuthType() == DatabricksAuthType.PAT
      ? new Pat( profile.getCredential() )
      : new OAuthM2M( profile.getHost(), profile.getClientId(), profile.getCredential(), http, Clock.systemUTC() );
  }

  /** A personal access token. */
  static final class Pat extends DatabricksAuth {
    private final SecretReference token;

    Pat( SecretReference token ) {
      this.token = token;
    }

    @Override public String bearerToken() {
      return token.resolve().reveal().trim();
    }
  }

  /**
   * OAuth machine to machine for a service principal: {@code POST <host>/oidc/v1/token}, client credentials, scope
   * {@code all-apis}. The access token is kept until a minute before it expires.
   */
  static final class OAuthM2M extends DatabricksAuth {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final URI host;
    private final String clientId;
    private final SecretReference clientSecret;
    private final HttpClient http;
    private final Clock clock;
    private String accessToken;
    private Instant expires = Instant.MIN;

    OAuthM2M( URI host, String clientId, SecretReference clientSecret, HttpClient http, Clock clock ) {
      this.host = host;
      this.clientId = clientId;
      this.clientSecret = clientSecret;
      this.http = http;
      this.clock = clock;
    }

    @Override public synchronized String bearerToken() throws IOException {
      if ( accessToken != null && clock.instant().isBefore( expires.minusSeconds( 60 ) ) ) {
        return accessToken;
      }
      String form = "grant_type=client_credentials&scope=all-apis";
      String basic = java.util.Base64.getEncoder().encodeToString(
        ( URLEncoder.encode( clientId, StandardCharsets.UTF_8 ) + ":"
          + URLEncoder.encode( clientSecret.resolve().reveal().trim(), StandardCharsets.UTF_8 ) )
          .getBytes( StandardCharsets.UTF_8 ) );
      HttpRequest request = HttpRequest.newBuilder( host.resolve( "/oidc/v1/token" ) )
        .timeout( Duration.ofSeconds( 30 ) )
        .header( "Authorization", "Basic " + basic )
        .header( "Content-Type", "application/x-www-form-urlencoded" )
        .POST( HttpRequest.BodyPublishers.ofString( form ) ).build();
      HttpResponse<String> response;
      try {
        response = http.send( request, HttpResponse.BodyHandlers.ofString() );
      } catch ( InterruptedException e ) {
        Thread.currentThread().interrupt();
        throw new IOException( "Databricks sign-in interrupted", e );
      }
      if ( response.statusCode() != 200 ) {
        throw new IOException( "Databricks sign-in for client " + clientId + " failed: HTTP " + response.statusCode() );
      }
      JsonNode body = JSON.readTree( response.body() );
      accessToken = body.path( "access_token" ).asText( null );
      if ( accessToken == null || accessToken.isEmpty() ) {
        throw new IOException( "Databricks sign-in for client " + clientId + ": no access token in the answer" );
      }
      expires = clock.instant().plusSeconds( body.path( "expires_in" ).asLong( 3600 ) );
      return accessToken;
    }
  }
}
