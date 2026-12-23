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
 * POJO representing session information used in API responses.
 * Contains only the session id that is needed for serialization.
 *
 * @author Hoth Team
 */
public class SessionInfo {

  private String id;

  /**
   * Default constructor for serialization/deserialization
   */
  public SessionInfo() {
  }

  /**
   * Constructor with parameters
   *
   * @param id the session identifier
   */
  public SessionInfo( String id ) {
    this.id = id;
  }

  /**
   * Constructor from an existing SessionInfo
   *
   * @param sessionInfo the sessionInfo to copy data from
   */
  public SessionInfo( SessionInfo sessionInfo ) {
    if ( sessionInfo != null ) {
      this.id = sessionInfo.getId();
    }
  }

  public String getId() {
    return id;
  }

  public void setId( String id ) {
    this.id = id;
  }


  @Override
  public String toString() {
    return "SessionInfo{" +
      "id='" + id + '\'' +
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

    SessionInfo that = (SessionInfo) o;

    return Objects.equals( id, that.id );
  }

  @Override
  public int hashCode() {
    return Objects.hash( id );
  }
}


