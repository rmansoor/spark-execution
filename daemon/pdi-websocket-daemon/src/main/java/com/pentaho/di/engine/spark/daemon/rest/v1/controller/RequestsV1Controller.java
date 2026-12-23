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

import com.pentaho.di.engine.spark.daemon.session.RequestData;
import com.pentaho.di.engine.spark.daemon.session.SessionTracker;
import com.pentaho.di.engine.spark.daemon.session.SessionTrackerHistory;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.RequestInfo;
import com.pentaho.di.engine.spark.daemon.rest.v1.converter.RequestInfoConverter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;

/**
 * Controller for managing requests data and responses.
 * Handles data retrieval and transformation for request-related endpoints.
 *
 * @author Hoth Team
 */
@Component
public class RequestsV1Controller {

  private static final Logger LOG = LoggerFactory.getLogger( RequestsV1Controller.class );

  @Autowired
  private SessionTracker sessionTracker;

  @Autowired
  private SessionTrackerHistory sessionTrackerHistory;

  @Autowired
  private RequestInfoConverter requestInfoConverter;

  /**
   * Retrieves all active request data from the session tracker and converts them to RequestInfo objects.
   *
   * @return Collection of RequestInfo objects representing active requests, or empty collection if no data
   */
  public Collection<RequestInfo> getAllActiveRequestData() {
    Map<String, RequestData> activeRequestData = sessionTracker.getAllRequestData();

    // Log the retrieval
    LOG.atDebug().log( "Active request data retrieved, count: {}",
      ( activeRequestData == null ? 0 : activeRequestData.size() ) );

    // Convert RequestData to RequestInfo and collect results
    if ( activeRequestData != null && !activeRequestData.isEmpty() ) {
      return activeRequestData.values().stream()
        .map( requestInfoConverter::toRequestsInfo )
        .filter( Objects::nonNull )
        .toList();
    }

    return Collections.emptyList();
  }

  /**
   * Retrieves all historical request data from the session tracker history.
   *
   * @return Collection of RequestInfo objects representing historical requests, or empty collection if no data
   */
  public Collection<RequestInfo> getAllHistoryRequestData() {
    Map<String, RequestInfo> historicalRequestData = sessionTrackerHistory.getAllRequestData();

    // Log the retrieval
    LOG.atDebug().log( "Historical request data retrieved, count: {}",
      ( historicalRequestData == null ? 0 : historicalRequestData.size() ) );

    // Return the values from the map, or empty collection if null
    if ( historicalRequestData != null && !historicalRequestData.isEmpty() ) {
      return historicalRequestData.values();
    }

    return Collections.emptyList();
  }
}

