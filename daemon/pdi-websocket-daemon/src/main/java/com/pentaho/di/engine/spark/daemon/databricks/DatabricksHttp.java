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

/**
 * One workspace's REST calls: the bearer token from {@link DatabricksAuth}, a timeout, and error answers turned into an
 * IOException that names the call, the HTTP status and Databricks' error code and message, never the token.
 */
final class DatabricksHttp {
  static final ObjectMapper JSON = new ObjectMapper();
  private final URI host;
  private final DatabricksAuth auth;
  private final HttpClient http;
  private final Duration timeout;

  DatabricksHttp( URI host, DatabricksAuth auth, HttpClient http, Duration timeout ) {
    this.host = host;
    this.auth = auth;
    this.http = http;
    this.timeout = timeout;
  }

  /** A request builder for a path on the workspace, such as {@code /api/2.2/jobs/runs/get?run_id=1}. */
  HttpRequest.Builder at( String pathAndQuery ) {
    return HttpRequest.newBuilder( host.resolve( pathAndQuery ) );
  }

  /** Sends the request; any answer other than 2xx becomes an IOException. */
  HttpResponse<String> send( HttpRequest.Builder builder ) throws IOException {
    return sendAllowing( builder, -1 );
  }

  /** Sends the request; {@code allowedStatus} (such as 404) is returned instead of becoming an error. */
  HttpResponse<String> sendAllowing( HttpRequest.Builder builder, int allowedStatus ) throws IOException {
    HttpRequest request = builder.timeout( timeout ).header( "Authorization", "Bearer " + auth.bearerToken() ).build();
    HttpResponse<String> response;
    try {
      response = http.send( request, HttpResponse.BodyHandlers.ofString() );
    } catch ( InterruptedException e ) {
      Thread.currentThread().interrupt();
      throw new IOException( "Databricks call interrupted: " + request.uri().getPath(), e );
    }
    if ( response.statusCode() / 100 != 2 && response.statusCode() != allowedStatus ) {
      throw error( request, response );
    }
    return response;
  }

  /** Sends the request and reads the answer as JSON (an empty answer is an empty object). */
  JsonNode json( HttpRequest.Builder builder ) throws IOException {
    String body = send( builder ).body();
    return body == null || body.isBlank() ? JSON.createObjectNode() : JSON.readTree( body );
  }

  private static IOException error( HttpRequest request, HttpResponse<String> response ) {
    String code = "";
    String message = "";
    String body = response.body() == null ? "" : response.body();
    try {
      JsonNode error = JSON.readTree( body );
      code = error.path( "error_code" ).asText( "" );
      message = error.path( "message" ).asText( "" );
    } catch ( IOException | RuntimeException notJson ) {
      // keep the status only
    }
    return new IOException( "Databricks " + request.method() + " " + request.uri().getPath() + ": HTTP "
      + response.statusCode() + ( code.isEmpty() ? "" : " " + code ) + ( message.isEmpty() ? "" : ": " + message ) );
  }
}
