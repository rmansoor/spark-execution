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
import jakarta.websocket.CloseReason;

/**
 * POJO representing close reason information for a websocket session used in API responses.
 *
 * @author Hoth Team
 */
public class CloseReasonInfo {

  private int closeCode;
  private String reasonPhrase;

  /**
   * Default constructor for serialization/deserialization
   */
  public CloseReasonInfo() {
  }

  /**
   * Constructor with parameters
   *
   * @param closeCode the close code
   * @param reasonPhrase the reason phrase
   */
  public CloseReasonInfo( int closeCode, String reasonPhrase ) {
    this.closeCode = closeCode;
    this.reasonPhrase = reasonPhrase;
  }

  /**
   * Constructor from a CloseReason
   *
   * @param closeReason the CloseReason to extract data from
   */
  public CloseReasonInfo( CloseReason closeReason ) {
    if ( closeReason != null ) {
      this.closeCode = closeReason.getCloseCode().getCode();
      this.reasonPhrase = closeReason.getReasonPhrase();
    }
  }

  public int getCloseCode() {
    return closeCode;
  }

  public void setCloseCode( int closeCode ) {
    this.closeCode = closeCode;
  }

  public String getReasonPhrase() {
    return reasonPhrase;
  }

  public void setReasonPhrase( String reasonPhrase ) {
    this.reasonPhrase = reasonPhrase;
  }

  @Override
  public String toString() {
    return "CloseReasonInfo{" +
      "closeCode=" + closeCode +
      ", reasonPhrase='" + reasonPhrase + '\'' +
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

    CloseReasonInfo that = (CloseReasonInfo) o;

    return closeCode == that.closeCode && Objects.equals( reasonPhrase, that.reasonPhrase );
  }

  @Override
  public int hashCode() {
    return Objects.hash( closeCode, reasonPhrase );
  }
}

