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

import java.util.Objects;

/**
 * POJO representing session endpoint information (session + close reason) used in API responses.
 *
 * @author Hoth Team
 */
public class EndpointInfo {

  private SessionInfo session;
  private CloseReasonInfo closeReason;

  /**
   * Default constructor for serialization/deserialization
   */
  public EndpointInfo() {
  }

  /**
   * Constructor with parameters
   *
   * @param session the session information
   * @param closeReason the close reason information
   */
  public EndpointInfo( SessionInfo session, CloseReasonInfo closeReason ) {
    this.session = session;
    this.closeReason = closeReason;
  }

  public SessionInfo getSession() {
    return session;
  }

  public void setSession( SessionInfo session ) {
    this.session = session;
  }

  public CloseReasonInfo getCloseReason() {
    return closeReason;
  }

  public void setCloseReason( CloseReasonInfo closeReason ) {
    this.closeReason = closeReason;
  }

  @Override
  public String toString() {
    return "SessionEndpointInfo{" +
      "session=" + session +
      ", closeReason=" + closeReason +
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

    EndpointInfo that = (EndpointInfo) o;

    return Objects.equals( session, that.session ) && Objects.equals( closeReason, that.closeReason );
  }

  @Override
  public int hashCode() {
    return Objects.hash( session, closeReason );
  }
}

