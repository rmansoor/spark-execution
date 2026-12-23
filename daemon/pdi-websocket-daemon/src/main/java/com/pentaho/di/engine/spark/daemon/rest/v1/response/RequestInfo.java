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

package com.pentaho.di.engine.spark.daemon.rest.v1.response;

import java.util.Date;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.StopReasonInfo;

/**
 * POJO representing request information used in API responses for both JSON and XML formats.
 * This class aggregates session information, close reasons, and Spark application details.
 *
 * @author Hoth Team
 */
public class RequestInfo {

  private String requestUUID;
  private Map<String, EndpointInfo> endpoints;
  private SparkAppInfo sparkApp;
  private Map<String, String> sparkConfig;
  private Date startTime;
  private Date completedTime;
  private StopReasonInfo stopReasonInfo;

  /**
   * Default constructor for serialization/deserialization
   */
  public RequestInfo() {
    this.endpoints = new HashMap<>();
    this.sparkConfig = new HashMap<>();
  }

  /**
   * Constructor with parameters
   *
   * @param requestUUID the request UUID
   * @param client the client session endpoint information
   * @param driver the driver session endpoint information
   * @param sparkApp the Spark application information
   */
  public RequestInfo( String requestUUID, EndpointInfo client, EndpointInfo driver,
                      SparkAppInfo sparkApp ) {
    this();
    this.requestUUID = requestUUID;
    this.sparkApp = sparkApp;
    if ( client != null ) {
      this.endpoints.put( "client", client );
    }
    if ( driver != null ) {
      this.endpoints.put( "driver", driver );
    }
  }

  public String getRequestUUID() {
    return requestUUID;
  }

  public void setRequestUUID( String requestUUID ) {
    this.requestUUID = requestUUID;
  }

  public Map<String, EndpointInfo> getEndpoints() {
    return endpoints;
  }

  public void setEndpoints( Map<String, EndpointInfo> endpoints ) {
    this.endpoints = endpoints;
  }

  public SparkAppInfo getSparkApp() {
    return sparkApp;
  }

  public void setSparkApp( SparkAppInfo sparkApp ) {
    this.sparkApp = sparkApp;
  }

  public Map<String, String> getSparkConfig() {
    return sparkConfig;
  }

  public void setSparkConfig( Map<String, String> sparkConfig ) {
    this.sparkConfig = sparkConfig;
  }

  public Date getStartTime() {
    return startTime == null ? null : new Date( startTime.getTime() );
  }

  public void setStartTime( Date startTime ) {
    this.startTime = startTime == null ? null : new Date( startTime.getTime() );
  }

  public Date getCompletedTime() {
    return completedTime == null ? null : new Date( completedTime.getTime() );
  }

  public void setCompletedTime( Date completedTime ) {
    this.completedTime = completedTime == null ? null : new Date( completedTime.getTime() );
  }

  public StopReasonInfo getStopReasonInfo() {
    return stopReasonInfo;
  }

  public void setStopReasonInfo( StopReasonInfo stopReasonInfo ) {
    this.stopReasonInfo = stopReasonInfo;
  }

  @Override
  public String toString() {
    return "RequestsInfo{" +
      "requestUUID='" + requestUUID + '\'' +
      ", sessionEndpointInfoMap=" + endpoints +
      ", sparkApp=" + sparkApp +
      ", sparkConfig=" + sparkConfig +
      ", startTime=" + startTime +
      ", completedTime=" + completedTime +
      ", stopReasonInfo=" + stopReasonInfo +
      '}';
  }

  @Override
  public boolean equals( Object o ) {
    if ( this == o ) {
      return true;
    }
    if ( o == null || getClass() != o.getClass() ) {
      return false;
    }

    RequestInfo that = (RequestInfo) o;

    return Objects.equals( requestUUID, that.requestUUID )
      && Objects.equals( endpoints, that.endpoints )
      && Objects.equals( sparkApp, that.sparkApp )
      && Objects.equals( startTime, that.startTime )
      && Objects.equals( completedTime, that.completedTime )
      && Objects.equals( stopReasonInfo, that.stopReasonInfo );
  }

  @Override
  public int hashCode() {
    return Objects.hash( requestUUID, endpoints, sparkApp, startTime, completedTime, stopReasonInfo );
  }
}

