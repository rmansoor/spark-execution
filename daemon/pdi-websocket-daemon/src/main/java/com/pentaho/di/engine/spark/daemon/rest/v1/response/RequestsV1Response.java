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

import com.pentaho.di.engine.spark.daemon.rest.v1.V1ApiConstants;
import java.util.Collection;

/**
 * Unified POJO response for requests endpoints (both active and historical).
 * Automatically serialized to JSON by Spring/Jackson.
 *
 * @author Hoth Team
 */
public class RequestsV1Response {
  private boolean success;
  private String type;
  private Collection<RequestInfo> requests;

  /**
   * Default constructor for serialization/deserialization
   */
  public RequestsV1Response() {
  }

  /**
   * Constructor with parameters
   *
   * @param success whether the request was successful
   * @param type the type of requests response ("active" or "history")
   * @param requests collection of request information
   */
  public RequestsV1Response( boolean success, String type, Collection<RequestInfo> requests ) {
    this.success = success;
    this.type = type;
    this.requests = requests;
  }

  public boolean isSuccess() {
    return success;
  }

  public void setSuccess( boolean success ) {
    this.success = success;
  }

  public String getType() {
    return type;
  }

  public void setType( String type ) {
    this.type = type;
  }

  public Collection<RequestInfo> getRequests() {
    return requests;
  }

  public void setRequests( Collection<RequestInfo> requests ) {
    this.requests = requests;
  }

  public String getVersion() {
    return V1ApiConstants.VERSION;
  }

  @Override
  public String toString() {
    return "RequestsV1Response{" +
      "success=" + success +
      ", type='" + type + '\'' +
      ", requests=" + requests +
      '}';
  }
}

