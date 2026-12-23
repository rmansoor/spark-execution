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

import com.pentaho.di.engine.spark.daemon.config.MessageLoader;
import com.pentaho.di.engine.spark.daemon.session.SessionTracker;
import com.pentaho.di.engine.spark.daemon.session.SessionTrackerHistory;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.RequestsV1Response;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.RequestInfo;
import com.pentaho.di.engine.spark.daemon.rest.v1.controller.RequestsV1Controller;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Collection;
import java.util.Collections;

/**
 * HTTP Endpoint for listing all active and historical request UUIDs processed by the Spark daemon.
 * <p>
 * <p>HTTP Requests:</p>
 * <ul>
 * <li>GET /requests/active - Returns active request list</li>
 * <li>GET /requests/history - Returns historical request list</li>
 * </ul>
 * <p>
 * <p>HTTP Response:</p>
 * <ul>
 * <li>JSON formatted response containing a success flag and list of request UUIDs</li>
 * </ul>
 *
 * @author Hoth Team
 */
@RestController
@RequestMapping( "/api/v1/requests" )
@SuppressWarnings( "unused" )
public class RequestsServerV1Endpoint {
  private static final Logger LOG = LoggerFactory.getLogger( RequestsServerV1Endpoint.class );
  private static final MessageLoader MESSAGE_LOADER =
    new MessageLoader( RequestsServerV1Endpoint.class );

  // Type constants
  private static final String ACTIVE = "active";
  private static final String HISTORY = "history";

  // messages
  private static final String ACTIVE_REQUESTS_RETRIEVED = "RequestsServerV1Endpoint.ActiveRequestsRetrieved";
  private static final String ERROR_RETRIEVING_REQUESTS = "RequestsServerV1Endpoint.ErrorRetrievingRequests";
  private static final String HISTORY_REQUESTS_RETRIEVED = "RequestsServerV1Endpoint.HistoryRequestsRetrieved";
  private static final String ERROR_RETRIEVING_HISTORY_REQUESTS =
    "RequestsServerV1Endpoint.ErrorRetrievingHistoryRequests";


  @Autowired
  private SessionTracker sessionTracker;

  @Autowired
  private SessionTrackerHistory sessionTrackerHistory;

  @Autowired
  private RequestsV1Controller requestsV1Controller;


  /**
   * GET endpoint that retrieves all active request data from the session tracker
   * and returns them in JSON format.
   * <p>
   * Response format on success with active requests:
   * <pre>
   * {
   *   "success": true,
   *   "type": "active",
   *   "requests": [
   *     {
   *       "requestUUID": "uuid1",
   *       "endpoints": {
   *         "client": {
   *           "session": {
   *             "id": "clientSession1"
   *           },
   *           "closeReason": null
   *         },
   *         "driver": {
   *           "session": {
   *             "id": "driverSession1"
   *           },
   *           "closeReason": null
   *         }
   *       },
   *       "sparkApp": {
   *         "appId": "app-20250108194539-0001",
   *         "state": {
   *           "name": "RUNNING",
   *           "isFinal": false
   *         }
   *       },
   *       "sparkConfig": {
   *         "spark.master": "sparkMaster1"
   *       },
   *       "startTime": "2025-01-08T19:45:39.123Z",
   *       "completedTime": null
   *     }
   *   ],
   *   "version": "1.0.0"
   * }
   * </pre>
   * <p>
   * Response format when there are no active requests:
   * <pre>
   * {
   *   "success": true,
   *   "type": "active",
   *   "requests": [],
   *   "version": "1.0.0"
   * }
   * </pre>
   * <p>
   * Response format on error:
   * <pre>
   * {
   *   "success": false,
   *   "type": "active",
   *   "requests": [],
   *   "version": "1.0.0"
   * }
   * </pre>
   *
   * @return ResponseEntity containing the active requests list or an error response
   */
  @GetMapping( value = "/active", produces = MediaType.APPLICATION_JSON_VALUE )
  public ResponseEntity<RequestsV1Response> getActiveRequests() {
    try {
      Collection<RequestInfo> requestInfoCollection = requestsV1Controller.getAllActiveRequestData();

      LOG.atDebug().log( MESSAGE_LOADER.get( ACTIVE_REQUESTS_RETRIEVED,
        ( requestInfoCollection == null ? -1 : requestInfoCollection.size() ) ) );

      // If activeRequestData is null, return success false with empty array
      if ( requestInfoCollection == null ) {
        return ResponseEntity.ok( new RequestsV1Response( false, ACTIVE, Collections.emptyList() ) );
      }

      return ResponseEntity.ok( new RequestsV1Response( true, ACTIVE, requestInfoCollection ) );
    } catch ( Exception e ) {
      LOG.atError().setCause( e ).log( MESSAGE_LOADER.get( ERROR_RETRIEVING_REQUESTS ) );
      return ResponseEntity.status( HttpStatus.INTERNAL_SERVER_ERROR )
        .body( new RequestsV1Response( false, ACTIVE, Collections.emptyList() ) );
    }
  }

  /**
   * GET endpoint that retrieves all historical request data from the session tracker history
   * and returns them in JSON format.
   * <p>
   * Response format on success with historical requests:
   * <pre>
   * {
   *   "success": true,
   *   "type": "history",
   *   "requests": [
   *     {
   *       "requestUUID": "uuid1",
   *       "endpoints": {
   *         "driver": {
   *           "session": {
   *             "id": "driverSession1"
   *           },
   *           "closeReason": null
   *         },
   *         "client": {
   *           "session": {
   *             "id": "clientSession1"
   *           },
   *           "closeReason": {
   *             "closeCode": 1000,
   *             "reasonPhrase": "some message"
   *           }
   *         }
   *       },
   *       "sparkApp": {
   *         "appId": "app-20250108194539-0001",
   *         "state": {
   *           "name": "FINISHED",
   *           "isFinal": true
   *         }
   *       },
   *       "sparkConfig": {
   *         "spark.master": "sparkMaster1"
   *       },
   *       "startTime": "2025-01-08T19:45:39.123Z",
   *       "completedTime": "2025-01-08T20:15:39.456Z"
   *     }
   *   ],
   *   "version": "1.0.0"
   * }
   * </pre>
   * <p>
   * Response format when there are no historical requests:
   * <pre>
   * {
   *   "success": true,
   *   "type": "history",
   *   "requests": [],
   *   "version": "1.0.0"
   * }
   * </pre>
   * <p>
   * Response format on error:
   * <pre>
   * {
   *   "success": false,
   *   "type": "history",
   *   "requests": [],
   *   "version": "1.0.0"
   * }
   * </pre>
   *
   * @return ResponseEntity containing the historical requests list or an error response
   */
  @GetMapping( value = "/history", produces = MediaType.APPLICATION_JSON_VALUE )
  public ResponseEntity<RequestsV1Response> getHistoricalRequests() {
    try {
      Collection<RequestInfo> requestInfoCollection = requestsV1Controller.getAllHistoryRequestData();

      // Log the retrieval
      LOG.atDebug().log( MESSAGE_LOADER.get( HISTORY_REQUESTS_RETRIEVED,
        requestInfoCollection.size() ) );

      // History is always successful - even if empty
      return ResponseEntity.ok( new RequestsV1Response( true, HISTORY, requestInfoCollection ) );
    } catch ( Exception e ) {
      LOG.atError().setCause( e ).log( MESSAGE_LOADER.get( ERROR_RETRIEVING_HISTORY_REQUESTS ) );
      return ResponseEntity.status( HttpStatus.INTERNAL_SERVER_ERROR )
        .body( new RequestsV1Response( false, HISTORY, Collections.emptyList() ) );
    }
  }
}

