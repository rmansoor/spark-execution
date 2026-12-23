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

package com.pentaho.di.engine.spark.daemon.rest.v1.endpoint;

import com.pentaho.di.engine.spark.daemon.rest.v1.controller.RequestV1Controller;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.CancelV1Response;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * HTTP endpoint for single-request operations.
 * <p>
 * HTTP Requests:
 * <ul>
 *   <li>{@code POST /api/v1/request/{requestUUID}/cancel} — cancel a running Spark job</li>
 * </ul>
 *
 * @author Hoth Team
 */
@RestController
@RequestMapping( "/api/v1/request" )
@SuppressWarnings( "unused" )
public class RequestServerV1Endpoint {

  private static final Logger LOG = LoggerFactory.getLogger( RequestServerV1Endpoint.class );

  @Autowired
  private RequestV1Controller requestV1Controller;

  /**
   * Cancels a running Spark job identified by its request UUID.
   * <p>
   * The endpoint resolves the cancel mechanism from the request's {@code spark.master}
   * configuration and delegates to the appropriate resource manager implementation.
   * Both active requests (PDI client still connected) and orphaned requests (client
   * disconnected; job still running in YARN or K8s) are handled.
   *
   * <pre>
   * Success (HTTP 200):
   * {
   *   "success": true,
   *   "requestUUID": "ff035d09-472b-4f7d-8cdf-916899d8d7d0",
   *   "message": "Cancel request submitted successfully",
   *   "sparkApp": { "appId": "application_1758641641747_0001", "state": null },
   *   "resourceManager": "yarn",
   *   "version": "1.0.0"
   * }
   *
   * Not found (HTTP 404):
   * { "success": false, "requestUUID": "...", "message": "Request UUID not found ..." }
   *
   * Already terminal (HTTP 409):
   * { "success": false, "requestUUID": "...", "message": "Request is already in a terminal state: FINISHED" }
   *
   * Error (HTTP 500):
   * { "success": false, "requestUUID": "...", "message": "Cancel failed: ..." }
   * </pre>
   *
   * @param requestUUID the UUID of the request to cancel
   * @return {@link ResponseEntity} wrapping a {@link CancelV1Response}
   */
  @PostMapping( value = "/{requestUUID}/cancel", produces = MediaType.APPLICATION_JSON_VALUE )
  public ResponseEntity<CancelV1Response> cancelRequest( @PathVariable( "requestUUID" ) String requestUUID ) {
    try {
      CancelV1Response response = requestV1Controller.cancelRequest( requestUUID );

      if ( !response.isSuccess() ) {
        return switch ( response.getStatusType() ) {
          case NOT_FOUND       -> ResponseEntity.status( HttpStatus.NOT_FOUND ).body( response );
          case ALREADY_TERMINAL -> ResponseEntity.status( HttpStatus.CONFLICT ).body( response );
          default              -> ResponseEntity.status( HttpStatus.INTERNAL_SERVER_ERROR ).body( response );
        };
      }

      return ResponseEntity.ok( response );
    } catch ( Exception e ) {
      LOG.atError().setCause( e ).log( "Unexpected error cancelling request '{}'", requestUUID );
      String detail = e.getMessage() != null ? e.getMessage() : "unexpected error";
      CancelV1Response errorResponse = CancelV1Response.error( requestUUID, detail, null );
      return ResponseEntity.status( HttpStatus.INTERNAL_SERVER_ERROR ).body( errorResponse );
    }
  }
}
