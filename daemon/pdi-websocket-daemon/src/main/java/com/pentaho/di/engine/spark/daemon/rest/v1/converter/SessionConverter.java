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

import com.pentaho.di.engine.spark.daemon.rest.v1.response.SessionInfo;
import jakarta.websocket.Session;
import org.springframework.stereotype.Component;

/**
 * Utility class for converting Session objects to SessionInfo POJOs.
 * This class provides factory methods and converters for creating SessionInfo objects
 * from websocket Session objects or other session information.
 *
 * @author Hoth Team
 */
@Component
public class SessionConverter {

  /**
   * Converts a Session object to a SessionInfo POJO.
   * This method safely handles null inputs by returning null.
   *
   * @param session the websocket Session to convert
   * @return a SessionInfo object containing the session's id, or null if session is null
   */
  public SessionInfo toSessionInfo( Session session ) {
    if ( session == null ) {
      return null;
    }
    return new SessionInfo( session.getId() );
  }

  /**
   * Converts a Session object to a SessionInfo POJO with explicit parameters.
   * This method provides an alternative way to create SessionInfo when you have explicit values.
   *
   * @param session the websocket Session to extract id from
   * @return a SessionInfo object with the same id, or null if session is null
   */
  public SessionInfo createSessionInfo( Session session ) {
    return toSessionInfo( session );
  }


  /**
   * Converts a SessionInfo object to another SessionInfo object (creates a defensive copy).
   * This is useful for creating immutable copies of SessionInfo objects.
   *
   * @param sessionInfo the SessionInfo to copy
   * @return a new SessionInfo object with the same values, or null if input is null
   */
  public SessionInfo copySessionInfo( SessionInfo sessionInfo ) {
    if ( sessionInfo == null ) {
      return null;
    }
    return new SessionInfo( sessionInfo );
  }

  /**
   * Checks if a Session is open and returns a SessionInfo representation.
   * Useful in conditional logic where you want to check and convert in one step.
   *
   * @param session the websocket Session to check and convert
   * @return a SessionInfo object if the session exists, null otherwise
   */
  public SessionInfo fromOpenSession( Session session ) {
    if ( session != null && session.isOpen() ) {
      return toSessionInfo( session );
    }
    return null;
  }

  /**
   * Safely extracts session information without throwing exceptions.
   * Returns a default SessionInfo if the session is null.
   *
   * @param session the websocket Session to extract information from
   * @param defaultSessionId the default session ID to use if session is null
   * @return a SessionInfo object, never null
   */
  public SessionInfo toSessionInfoSafe( Session session, String defaultSessionId ) {
    if ( session != null ) {
      return toSessionInfo( session );
    }
    return new SessionInfo( defaultSessionId );
  }

  /**
   * Safely extracts session information with a default session id.
   * Returns a SessionInfo object with the default id if the session is null.
   *
   * @param session the websocket Session to extract information from
   * @return a SessionInfo object, never null
   */
  public SessionInfo toSessionInfoSafe( Session session ) {
    return toSessionInfoSafe( session, "unknown" );
  }
}

