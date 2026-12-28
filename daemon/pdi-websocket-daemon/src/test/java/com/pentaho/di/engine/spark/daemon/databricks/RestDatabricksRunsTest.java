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

import com.sun.net.httpserver.HttpServer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** The Jobs API client against a local fake workspace. */
public class RestDatabricksRunsTest {
  private HttpServer server;
  private URI host;
  private final List<String> requests = new ArrayList<>();
  private final List<String> authorizations = new ArrayList<>();
  private final List<String> bodies = new ArrayList<>();
  private int tokenCalls;
  private final HttpClient http = HttpClient.newHttpClient();

  @Before
  public void start() throws IOException {
    server = HttpServer.create( new InetSocketAddress( "127.0.0.1", 0 ), 0 );
    server.createContext( "/", exchange -> {
      String path = exchange.getRequestURI().toString();
      requests.add( exchange.getRequestMethod() + " " + path );
      authorizations.add( exchange.getRequestHeaders().getFirst( "Authorization" ) );
      bodies.add( new String( exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8 ) );
      int status = 200;
      String body;
      if ( path.startsWith( "/oidc/v1/token" ) ) {
        tokenCalls++;
        body = "{\"access_token\":\"tok-" + tokenCalls + "\",\"token_type\":\"Bearer\",\"expires_in\":3600}";
      } else if ( path.equals( "/api/2.2/jobs/runs/get?run_id=42" ) ) {
        body = "{\"run_id\":42,\"state\":{\"life_cycle_state\":\"TERMINATED\",\"result_state\":\"FAILED\","
          + "\"state_message\":\"Library installation failed\"}}";
      } else if ( path.equals( "/api/2.2/jobs/runs/get?run_id=43" ) ) {
        body = "{\"run_id\":43,\"state\":{\"life_cycle_state\":\"RUNNING\"}}";
      } else if ( path.equals( "/api/2.2/jobs/runs/submit" ) ) {
        body = "{\"run_id\":991}";
      } else if ( path.equals( "/api/2.2/jobs/runs/cancel" ) ) {
        body = "{}";
      } else {
        status = 400;
        body = "{\"error_code\":\"INVALID_PARAMETER_VALUE\",\"message\":\"Run 404 does not exist.\"}";
      }
      byte[] bytes = body.getBytes( StandardCharsets.UTF_8 );
      exchange.sendResponseHeaders( status, bytes.length );
      try ( OutputStream out = exchange.getResponseBody() ) {
        out.write( bytes );
      }
    } );
    server.start();
    host = URI.create( "http://127.0.0.1:" + server.getAddress().getPort() );
  }

  @After
  public void stop() {
    server.stop( 0 );
  }

  private static SecretReference env( String name, String value ) {
    return SecretReference.parse( "env:" + name, Map.of( name, value )::get );
  }

  @Test
  public void statusReadsTheRunStateWithTheToken() throws IOException {
    RestDatabricksRuns runs = new RestDatabricksRuns( host, new DatabricksAuth.Pat( env( "T", "dapi-test\n" ) ), http );
    DatabricksRunStatus failed = runs.status( 42 );
    assertEquals( "TERMINATED", failed.getLifeCycleState() );
    assertEquals( "FAILED", failed.getResultState() );
    assertEquals( "Library installation failed", failed.getStateMessage() );
    DatabricksRunStatus running = runs.status( 43 );
    assertEquals( "RUNNING", running.getLifeCycleState() );
    assertEquals( null, running.getResultState() );
    assertEquals( "Bearer dapi-test", authorizations.get( 0 ) );
  }

  @Test
  public void submitPostsTheRequestAndReturnsTheRunId() throws IOException {
    com.fasterxml.jackson.databind.node.ObjectNode request =
      new com.fasterxml.jackson.databind.ObjectMapper().createObjectNode().put( "run_name", "t (req-1)" );
    long runId = new RestDatabricksRuns( host, new DatabricksAuth.Pat( env( "T", "dapi-test" ) ), http ).submit( request );
    assertEquals( 991, runId );
    assertEquals( "POST /api/2.2/jobs/runs/submit", requests.get( 0 ) );
    assertEquals( "{\"run_name\":\"t (req-1)\"}", bodies.get( 0 ) );
  }

  @Test
  public void cancelPostsTheRunId() throws IOException {
    new RestDatabricksRuns( host, new DatabricksAuth.Pat( env( "T", "dapi-test" ) ), http ).cancel( 42 );
    assertEquals( "POST /api/2.2/jobs/runs/cancel", requests.get( 0 ) );
    assertEquals( "{\"run_id\":42}", bodies.get( 0 ) );
  }

  @Test
  public void anErrorAnswerNamesTheCodeAndMessageButNotTheToken() {
    try {
      new RestDatabricksRuns( host, new DatabricksAuth.Pat( env( "T", "dapi-secret-value" ) ), http ).status( 404 );
      fail( "expected an error" );
    } catch ( IOException e ) {
      assertEquals( "Databricks GET /api/2.2/jobs/runs/get: HTTP 400 INVALID_PARAMETER_VALUE: Run 404 does not exist.",
        e.getMessage() );
      assertFalse( e.getMessage().contains( "dapi-secret-value" ) );
    }
  }

  @Test
  public void oauthM2MSignsInOnceAndReusesTheTokenUntilShortlyBeforeItExpires() throws IOException {
    Instant[] now = { Instant.parse( "2026-12-27T12:00:00Z" ) };
    Clock clock = new Clock() {
      @Override public ZoneOffset getZone() {
        return ZoneOffset.UTC;
      }

      @Override public Clock withZone( java.time.ZoneId zone ) {
        return this;
      }

      @Override public Instant instant() {
        return now[ 0 ];
      }
    };
    DatabricksAuth auth = new DatabricksAuth.OAuthM2M( host, "sp-client", env( "S", "sp-secret" ), http, clock );
    RestDatabricksRuns runs = new RestDatabricksRuns( host, auth, http );
    runs.status( 43 );
    runs.status( 43 );
    assertEquals( 1, tokenCalls );
    assertEquals( "POST /oidc/v1/token", requests.get( 0 ) );
    assertEquals( "Basic " + Base64.getEncoder().encodeToString( "sp-client:sp-secret".getBytes( StandardCharsets.UTF_8 ) ),
      authorizations.get( 0 ) );
    assertEquals( "grant_type=client_credentials&scope=all-apis", bodies.get( 0 ) );
    assertEquals( "Bearer tok-1", authorizations.get( 1 ) );
    now[ 0 ] = now[ 0 ].plusSeconds( 3600 - 59 ); // within the last minute: sign in again
    runs.status( 43 );
    assertEquals( 2, tokenCalls );
    assertTrue( authorizations.get( authorizations.size() - 1 ).equals( "Bearer tok-2" ) );
  }

  @Test
  public void aFailedSignInNamesTheClientButNotTheSecret() {
    server.removeContext( "/" );
    server.createContext( "/", exchange -> {
      exchange.sendResponseHeaders( 401, -1 );
      exchange.close();
    } );
    try {
      new DatabricksAuth.OAuthM2M( host, "sp-client", env( "S", "sp-secret" ), http, Clock.systemUTC() ).bearerToken();
      fail( "expected an error" );
    } catch ( IOException e ) {
      assertEquals( "Databricks sign-in for client sp-client failed: HTTP 401", e.getMessage() );
    }
  }
}
