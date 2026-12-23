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
 * POJO representing stop reason information for a completed request, used in API responses.
 * Analogous to {@link CloseReasonInfo} for WebSocket close reasons, this captures the
 * application-level reason a transformation stopped: its outcome status, a human-readable
 * reason phrase, and any associated error message.
 *
 * @author Hoth Team
 */
public class StopReasonInfo {

  private String status;
  private String reasonPhrase;
  private String errorMessage;

  /**
   * Default constructor for serialization/deserialization
   */
  public StopReasonInfo() {
  }

  /**
   * Constructor with parameters
   *
   * @param status       the stop status (e.g. "SUCCESS", "FAILED", "SESSION_KILLED")
   * @param reasonPhrase a human-readable description of why the transformation stopped
   * @param errorMessage the error message from the Spark driver, or null if none
   */
  public StopReasonInfo( String status, String reasonPhrase, String errorMessage ) {
    this.status = status;
    this.reasonPhrase = reasonPhrase;
    this.errorMessage = errorMessage;
  }

  public String getStatus() {
    return status;
  }

  public void setStatus( String status ) {
    this.status = status;
  }

  public String getReasonPhrase() {
    return reasonPhrase;
  }

  public void setReasonPhrase( String reasonPhrase ) {
    this.reasonPhrase = reasonPhrase;
  }

  public String getErrorMessage() {
    return errorMessage;
  }

  public void setErrorMessage( String errorMessage ) {
    this.errorMessage = errorMessage;
  }

  @Override
  public String toString() {
    return "StopReasonInfo{" +
      "status='" + status + '\'' +
      ", reasonPhrase='" + reasonPhrase + '\'' +
      ", errorMessage='" + errorMessage + '\'' +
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

    StopReasonInfo that = (StopReasonInfo) o;

    return Objects.equals( status, that.status )
      && Objects.equals( reasonPhrase, that.reasonPhrase )
      && Objects.equals( errorMessage, that.errorMessage );
  }

  @Override
  public int hashCode() {
    return Objects.hash( status, reasonPhrase, errorMessage );
  }
}
