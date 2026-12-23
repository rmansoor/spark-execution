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

package com.pentaho.di.engine.spark.daemon.rest.v1.converter;

import com.pentaho.di.engine.spark.daemon.rest.v1.response.CloseReasonInfo;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.EndpointInfo;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.RequestInfo;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.SessionInfo;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.SparkAppInfo;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.StopReasonInfo;
import com.pentaho.di.engine.spark.daemon.session.RequestData;
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.SparkResourceManagerService;
import jakarta.websocket.CloseReason;
import org.apache.spark.launcher.SparkAppHandle;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.Date;

/**
 * Utility class for converting RequestData objects to RequestsInfo POJOs.
 * This class provides factory methods and converters for creating RequestsInfo objects
 * from RequestData objects, handling the extraction of session information and mapping to
 * the endpoint-specific format.
 *
 * @author Hoth Team
 */
@Component
public class RequestInfoConverter {

  @Autowired
  private SessionConverter sessionConverter;

  @Autowired
  private SparkAppConverter sparkAppConverter;

  @Autowired
  private SparkResourceManagerService sparkResourceManagerService;


  /**
   * Converts a RequestData object to a RequestsInfo POJO.
   * This method safely handles null inputs by returning null.
   * <p>
   * Extracts:
   * - request UUID
   * - client session information mapped to "client" key
   * - driver session information mapped to "driver" key
   * - spark application information (if available)
   *
   * @param requestData the RequestData to convert
   * @return a RequestsInfo object containing the request's information, or null if requestData is null
   */
  public RequestInfo toRequestsInfo( RequestData requestData ) {
    if ( requestData == null ) {
      return null;
    }

    RequestInfo requestInfo = new RequestInfo();
    requestInfo.setRequestUUID( requestData.getRequestID() );
    requestInfo.setStartTime( (Date) requestData.getProperties().get( "startTime" ) );
    requestInfo.setCompletedTime( (Date) requestData.getProperties().get( "completedTime" ) );

    // Create the session endpoint info map
    java.util.Map<String, EndpointInfo> sessionMap = new java.util.HashMap<>();

    // Extract client session information
    if ( requestData.getClientSession() != null ) {
      SessionInfo clientSessionInfo = sessionConverter.toSessionInfo( requestData.getClientSession() );

      // Get close reason from session user properties
      CloseReason closeReason = requestData.getClientCloseReason();
      CloseReasonInfo closeReasonInfo = null;
      if ( closeReason != null ) {
        closeReasonInfo = new CloseReasonInfo( closeReason );
      }

      sessionMap.put( "client", new EndpointInfo( clientSessionInfo, closeReasonInfo ) );
    }

    // Extract driver session information
    if ( requestData.getDriverSession() != null ) {
      SessionInfo driverSessionInfo = sessionConverter.toSessionInfo( requestData.getDriverSession() );

      // Driver close reason not supported at this time
      sessionMap.put( "driver", new EndpointInfo( driverSessionInfo, null ) );
    }

    SparkAppHandle sparkAppHandle = requestData.getSparkAppHandle();
    SparkAppInfo sparkAppInfo = null;
    if ( sparkAppHandle != null ) {
      sparkAppInfo = sparkAppConverter.toSparkAppInfo( sparkAppHandle );
    }

    // Let the resource manager service resolve the final SparkAppInfo.
    // For most resource managers this simply returns sparkAppInfo as-is.
    // For Kubernetes, it returns the live-updated instance from RequestData instead.
    requestInfo.setSparkApp( sparkResourceManagerService.resolveSparkAppInfo( requestData, sparkAppInfo ) );

    requestInfo.setEndpoints( sessionMap );

    String stopStatus = requestData.getStopStatus();
    String reasonPhrase = requestData.getStopReason();
    String errorMessage = requestData.getErrorMessage();
    if ( stopStatus != null || reasonPhrase != null || errorMessage != null ) {
      requestInfo.setStopReasonInfo( new StopReasonInfo( stopStatus, reasonPhrase, errorMessage ) );
    }

    requestInfo.getSparkConfig().putAll( requestData.getSparkConfig() );

    return requestInfo;
  }

  /**
   * Converts a RequestData object to a RequestsInfo POJO with explicit parameters.
   * This method provides an alternative way to create RequestsInfo when you have explicit values.
   *
   * @param requestData the RequestData to extract information from
   * @return a RequestsInfo object with the extracted information, or null if requestData is null
   */
  public RequestInfo createRequestsInfo( RequestData requestData ) {
    return toRequestsInfo( requestData );
  }

  /**
   * Safely extracts request information without throwing exceptions.
   * Returns a default RequestsInfo with null sessions if the requestData is null.
   *
   * @param requestData        the RequestData to extract information from
   * @param defaultRequestUUID the default request UUID to use if requestData is null
   * @return a RequestsInfo object, never null
   */
  public RequestInfo toRequestsInfoSafe( RequestData requestData, String defaultRequestUUID ) {
    if ( requestData != null ) {
      return toRequestsInfo( requestData );
    }
    RequestInfo requestInfo = new RequestInfo();
    requestInfo.setRequestUUID( defaultRequestUUID );
    return requestInfo;
  }

  /**
   * Safely extracts request information with a default unknown UUID.
   * Returns a RequestsInfo object with unknown UUID if the requestData is null.
   *
   * @param requestData the RequestData to extract information from
   * @return a RequestsInfo object, never null
   */
  public RequestInfo toRequestsInfoSafe( RequestData requestData ) {
    return toRequestsInfoSafe( requestData, "unknown" );
  }
}

