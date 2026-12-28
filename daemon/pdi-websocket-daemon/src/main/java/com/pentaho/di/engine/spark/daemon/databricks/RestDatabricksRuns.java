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
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/** {@link DatabricksRuns} over the Jobs API 2.2 with the JDK's HTTP client. */
public class RestDatabricksRuns implements DatabricksRuns {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final Duration TIMEOUT = Duration.ofSeconds( 30 );
  private final URI host;
  private final DatabricksAuth auth;
  private final HttpClient http;

  public RestDatabricksRuns( URI host, DatabricksAuth auth, HttpClient http ) {
    this.host = host;
    this.auth = auth;
    this.http = http;
  }

  @Override public long submit( JsonNode request ) throws IOException {
    JsonNode answer = call( HttpRequest.newBuilder( host.resolve( "/api/2.2/jobs/runs/submit" ) )
      .header( "Content-Type", "application/json" )
      .POST( HttpRequest.BodyPublishers.ofString( JSON.writeValueAsString( request ) ) ) );
    JsonNode runId = answer.path( "run_id" );
    if ( !runId.canConvertToLong() ) {
      throw new IOException( "Databricks runs/submit: the answer has no run_id" );
    }
    return runId.asLong();
  }

  @Override public DatabricksRunStatus status( long runId ) throws IOException {
    JsonNode run = call( HttpRequest.newBuilder( host.resolve( "/api/2.2/jobs/runs/get?run_id=" + runId ) ).GET() );
    JsonNode state = run.path( "state" );
    String lifeCycle = state.path( "life_cycle_state" ).asText( null );
    if ( lifeCycle == null ) {
      throw new IOException( "Databricks run " + runId + ": the answer has no state.life_cycle_state" );
    }
    return new DatabricksRunStatus( lifeCycle, state.path( "result_state" ).asText( null ),
      state.path( "state_message" ).asText( "" ) );
  }

  @Override public void cancel( long runId ) throws IOException {
    call( HttpRequest.newBuilder( host.resolve( "/api/2.2/jobs/runs/cancel" ) )
      .header( "Content-Type", "application/json" )
      .POST( HttpRequest.BodyPublishers.ofString( "{\"run_id\":" + runId + "}" ) ) );
  }

  /** Sends the request with the bearer token; an error answer becomes an IOException with Databricks' error code. */
  JsonNode call( HttpRequest.Builder builder ) throws IOException {
    HttpRequest request = builder.timeout( TIMEOUT ).header( "Authorization", "Bearer " + auth.bearerToken() ).build();
    HttpResponse<String> response;
    try {
      response = http.send( request, HttpResponse.BodyHandlers.ofString() );
    } catch ( InterruptedException e ) {
      Thread.currentThread().interrupt();
      throw new IOException( "Databricks call interrupted: " + request.uri().getPath(), e );
    }
    String body = response.body() == null ? "" : response.body();
    if ( response.statusCode() / 100 != 2 ) {
      String code = "";
      String message = "";
      try {
        JsonNode error = JSON.readTree( body );
        code = error.path( "error_code" ).asText( "" );
        message = error.path( "message" ).asText( "" );
      } catch ( IOException notJson ) {
        // keep the status only
      }
      throw new IOException( "Databricks " + request.method() + " " + request.uri().getPath() + ": HTTP "
        + response.statusCode() + ( code.isEmpty() ? "" : " " + code ) + ( message.isEmpty() ? "" : ": " + message ) );
    }
    return body.isBlank() ? JSON.createObjectNode() : JSON.readTree( body );
  }
}
