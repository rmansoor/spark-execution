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

package com.pentaho.di.engine.spark.daemon.session;

import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import com.pentaho.di.engine.spark.daemon.session.events.SessionTrackerEvent;
import com.pentaho.di.engine.spark.daemon.spark.ExecutionRequestUtil;
import com.pentaho.di.engine.spark.daemon.validation.ValidatorHelper;
import org.pentaho.di.engine.api.remote.ExecutionRequest;
import org.pentaho.di.i18n.BaseMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import jakarta.websocket.Session;

import java.security.Principal;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * This singleton class keeps track of the requests and Driver Session, this way the daemon
 * knows which driver session is running which request. More than that for each driver request
 * execution event which client made that request so he can receive the events.
 * <p>Remember that for the same user there may be one or more Drive Sessions. For example:</p>
 * <ul>
 * <li>user A makes req 1 with driver memory set to 5GB</li>
 * <li>user A makes req 2 with driver memory set to 6GB</li>
 * </ul>
 * <p>If the order of the requests were reversed, only one session would be created.</p>
 *
 * @author fcamara
 */

@Component
public class SessionTracker {
  private static final Class<?> PKG = SessionTracker.class;
  private static final Logger LOG = LoggerFactory.getLogger( SessionTracker.class );

  // Message keys
  private static final String ADDING_REQUEST = "SessionTracker.AddingRequest";
  private static final String TOTAL_ACTIVE_REQUESTS = "SessionTracker.TotalActiveRequests";
  private static final String REMOVING_REQUEST = "SessionTracker.RemovingRequest";
  private static final String SUCCESSFULLY_REMOVED_REQUEST = "SessionTracker.SuccessfullyRemovedRequest";
  private static final String REQUEST_NOT_FOUND = "SessionTracker.RequestNotFound";
  private static final String LOOKING_FOR_DRIVER_SESSION = "SessionTracker.LookingForDriverSession";
  private static final String FOUND_REUSABLE_DRIVER_SESSION = "SessionTracker.FoundReusableDriverSession";
  private static final String NO_SUITABLE_DRIVER_SESSION = "SessionTracker.NoSuitableDriverSession";

  // userId, DriverSession
  private final Map<String, ArrayList<DriverSession>> driverSessionCache;
  // requestId, ClientSession
  private final Map<String, RequestData> requestDataCache;

  // events that get fired to track
  private final List<SessionTrackerEvent> sessionTrackerEvents;
  private final ExecutionRequestUtil executionRequestUtil;
  private final SessionHelper sessionHelper;

  @Autowired
  public SessionTracker( ExecutionRequestUtil executionRequestUtil, SessionHelper sessionHelper,
                        @Autowired( required = false ) List<SessionTrackerEvent> sessionTrackerEvents ) {
    this.requestDataCache = new HashMap<>();
    this.driverSessionCache = new HashMap<>();
    this.executionRequestUtil = executionRequestUtil;
    this.sessionHelper = sessionHelper;
    this.sessionTrackerEvents = sessionTrackerEvents;
  }

  /**
   * Returns the client websocket session responsible for the specified request identifier
   * <code>null</code> if no request with the specified identifier found.
   *
   * @param requestId a string specifying the request identifier
   * @return the client websocket session
   */
  public Session fetchClientSessionByRequestId( String requestId ) {
    RequestData requestData = requestDataCache.get( requestId );
    return requestData == null ? null : requestData.getClientSession();
  }

  /**
   * Returns true if the execution request is with spark context reuse, false otherwise
   *
   * @param requestId a string specifying the request identifier
   * @return true if the execution request is with spark context reuse, false otherwise
   */
  public boolean executeWithSparkContextReuse( String requestId ) {
    RequestData requestData = requestDataCache.get( requestId );
    return requestData == null ? Boolean.FALSE : requestData.isReuseSparkContext();
  }

  /**
   * Returns the execution request message for the specified request identifier
   * <code>null</code> if no request message with the specified identifier found.
   *
   * @param requestId a string specifying the request identifier
   * @return execution request message
   */
  public ExecutionRequest fetchRequestMessageByRequestId( String requestId ) {
    RequestData requestData = requestDataCache.get( requestId );
    return requestData == null ? null : requestData.getExecutionRequest();
  }

  /**
   * Adds the specified client request to the cache.
   *
   * @param config                 driver execution config properties
   * @param clientWebsocketSession websocket session between client and daemon
   * @param requestMessage         request message sent by the client
   * @return request data added to the cache
   */
  public RequestData addRequest( ApplicationProperties config, Session clientWebsocketSession,
                          ExecutionRequest requestMessage ) {
    final String requestId = requestMessage.getRequestId();
    LOG.info( BaseMessages.getString( PKG, ADDING_REQUEST, requestId, clientWebsocketSession.getId() ) );
    final RequestData requestData = createRequestData( config, clientWebsocketSession, requestMessage );
    requestDataCache.put( requestData.getRequestID(), requestData );
    LOG.debug( BaseMessages.getString( PKG, TOTAL_ACTIVE_REQUESTS, requestDataCache.size() ) );
    Optional.ofNullable( sessionTrackerEvents ).ifPresent( trackers -> trackers.forEach( tracker -> tracker
      .afterAddRequest( requestId, requestData ) ) );
    return requestData;
  }

  /**
   * Creates RequestData object from the provided parameters.
   *
   * @param applicationProperties application properties
   * @param session               client websocket session
   * @param executionRequest      execution request message
   * @return RequestData object
   */
  RequestData createRequestData( ApplicationProperties applicationProperties, Session session,
                                ExecutionRequest executionRequest ) {
    final String requestId = executionRequest.getRequestId();
    final String userId = sessionHelper.getUserId( applicationProperties, executionRequest.getActingPrincipal() );
    final boolean reuseSparkContext = executionRequest.isToReuseSparkContext();
    final String executorMemory = applicationProperties.getSparkExecutorMemory();
    final String driverMemory = applicationProperties.getSparkDriverMemory();
    final String sparkAppName = executionRequestUtil.getTransformationName( executionRequest );
    Map<String, Object> properties = new ConcurrentHashMap<>();
    properties.put( "startTime", new Date() );

    return new RequestData.Builder()
      .withRequestID( requestId )
      .withUserID( userId )
      .withClientSession( session )
      .withExecutionRequest( executionRequest )
      .withReuseSparkContext( reuseSparkContext )
      .withExecutorMemory( executorMemory )
      .withDriverMemory( driverMemory )
      .withProperties( properties )
      .withSparkConfig( Map.of(
        "spark.master", applicationProperties.getSparkMaster(),
        "spark.app.name", sparkAppName
      ) )
      .build();
  }

  /**
   * Remove the specified request from the requests cache.
   *
   * @param requestId a string specifying the request identifier
   * @return  RequestData
   */
  public RequestData removeRequest( final String requestId ) {
    if ( requestId != null ) {
      LOG.info( BaseMessages.getString( PKG, REMOVING_REQUEST, requestId ) );
      final RequestData requestData = requestDataCache.remove( requestId );
      if ( requestData != null ) {
        LOG.debug( BaseMessages.getString( PKG, SUCCESSFULLY_REMOVED_REQUEST, requestId ) );
        requestData.getProperties().put( "completedTime", new Date() );
      } else {
        LOG.warn( BaseMessages.getString( PKG, REQUEST_NOT_FOUND, requestId ) );
      }
      Optional.ofNullable( sessionTrackerEvents )
        .ifPresent( trackers -> trackers.forEach( tracker -> tracker.afterRemoveRequest( requestId, requestData ) ) );
      return requestData;
    }
    return null;
  }

  //driver session methods

  /**
   * Returns the driver websocket session that suits the following parameters:
   * <ul>
   * <li>Driver Session user is the same from the client execution request</li>
   * <li>Driver Session memory setting is bigger or equal than the request configuration setting</li>
   * <li>Driver Session executor memory setting is bigger or equal than the request configuration setting</li>
   * </ul>
   * <code>null</code> if no driver websocket session suits the execution request parameters.
   *
   * @param config    driver execution attributes
   * @param principal websocket session between client and daemon
   * @return driver websocket session
   */
  public Session getDriverSession( ApplicationProperties config, Principal principal ) {
    DriverSession driverSession = null;
    String user = sessionHelper.getUserId( config, principal );
    LOG.debug( BaseMessages.getString( PKG, LOOKING_FOR_DRIVER_SESSION, user ) );
    ArrayList<DriverSession> driverSessions = driverSessionCache.get( user );
    if ( driverSessions != null && !driverSessions.isEmpty() ) {
      driverSession = driverSessions.stream()
        .filter( dSession -> dSession.canReuseThisSession()
          && ValidatorHelper.getMemAsBytes( dSession.getDriverMemory() )
          >= ValidatorHelper.getMemAsBytes( config.getSparkDriverMemory() )
          && ValidatorHelper.getMemAsBytes( dSession.getExecutorMemory() )
          >= ValidatorHelper.getMemAsBytes( config.getSparkExecutorMemory() ) ).findFirst().orElse( null );
    }

    if ( driverSession != null ) {
      LOG.debug( BaseMessages.getString( PKG, FOUND_REUSABLE_DRIVER_SESSION, user ) );
    } else {
      LOG.debug( BaseMessages.getString( PKG, NO_SUITABLE_DRIVER_SESSION, user ) );
    }
    return driverSession == null ? null : driverSession.getWebsocketDriverSession();
  }

  /**
   * Returns the driver websocket session associated with the specified client websocket session
   * <code>null</code> if no driver websocket session is associated with the specified client websocket session
   *
   * @param clientWebsocketSession websocket session between client and daemon
   * @return driver websocket session
   */
  public Session getDriverSession( Session clientWebsocketSession ) {
    RequestData clientSession = requestDataCache.values().stream()
      .filter( requestData -> requestData.getClientSession().getId().equals( clientWebsocketSession.getId() ) )
      .findFirst()
      .orElse( null );
    return clientSession != null ? clientSession.getDriverSession() : null;
  }

  /**
   * Return all the requests data being processed by the specified driver websocket session
   *
   * @param driverWebsocketSession websocket session between daemon and the driver
   * @return request data list
   */
  public List<RequestData> getRequestsData( Session driverWebsocketSession ) {
    return requestDataCache.values().stream()
      .filter( requestData -> requestData.getDriverSession() != null && requestData.getDriverSession().getId()
        .equals( driverWebsocketSession.getId() ) ).collect(
        Collectors.toList() );
  }

  /**
   * Return the request identifier being processed for the specified client websocket session
   *
   * @param clientWebsocketSession client websocket session
   * @return request identifier
   */
  public String getRequestId( Session clientWebsocketSession ) {
    RequestData requestDatafound = requestDataCache.values().stream()
      .filter( requestData -> requestData.getClientSession() != null && requestData.getClientSession().getId()
        .equals( clientWebsocketSession.getId() ) ).findFirst().orElse( null );
    return requestDatafound == null ? null : requestDatafound.getRequestID();
  }

  /**
   * Adds to the cache the driver session that is processing the specified request id
   * and updates the driver session information in the request data
   *
   * @param requestId              request identifier
   * @param driverWebsocketSession websocket session between driver and daemon
   */
  public void addDriverSession( String requestId, Session driverWebsocketSession ) {
    RequestData requestData = requestDataCache.get( requestId );
    if ( requestData != null ) {
      requestData.setDriverSession( driverWebsocketSession );
      ArrayList<DriverSession> driverSessions =
        driverSessionCache.get( requestData.getUserID() );
      if ( driverSessions == null ) {
        driverSessions = new ArrayList<>();
      }
      driverSessions.add( new DriverSession( driverWebsocketSession, requestData ) );
      driverSessionCache.put( requestData.getUserID(), driverSessions );
    }
  }

  /**
   * Updates the driver session information in the request data
   *
   * @param requestId              request identifier
   * @param driverWebsocketSession websocket session between client and daemon
   */
  public void setDriverSession( String requestId, Session driverWebsocketSession ) {
    RequestData requestData = requestDataCache.get( requestId );
    if ( requestData != null ) {
      requestData.setDriverSession( driverWebsocketSession );
    }
  }

  /**
   * Remove the specified request from the cache.
   *
   * @param userID          user identifier
   * @param driverSessionID driver websocket session id
   */
  public void removeDriverSession( String userID, String driverSessionID ) {
    ArrayList<DriverSession> driverSessions = driverSessionCache.get( userID );
    if ( driverSessions != null ) {
      driverSessions.stream().filter( driverSession -> driverSession.getSessionID().equals( driverSessionID ) )
        .findFirst().ifPresent( driverSessions::remove );
      if ( driverSessions.isEmpty() ) {
        driverSessionCache.remove( userID );
      }
    }
  }

  /**
   * Return the total driver session in cache
   *
   * @return total driver session in cache
   */
  public int totalDriverSessions() {
    return driverSessionCache.values().stream().mapToInt( ArrayList::size ).sum();
  }

  /**
   * Return the total driver session in cache for the specified user
   *
   * @return total driver session in cache
   */
  public int totalDriverSessions( String user ) {
    ArrayList userDriverSession;
    return ( userDriverSession = driverSessionCache.get( user ) ) == null ? 0 : userDriverSession.size();
  }

  /**
   * Return true if user exists in drive cache
   *
   * @return total driver session in cache
   */
  public boolean userInDriverCache( String user ) {
    return driverSessionCache.containsKey( user );
  }

  /**
   * Return the total requests data in cache
   *
   * @return total driver session in cache
   */
  public int totalRequestsData() {
    return requestDataCache.size();
  }

  /**
   * Return the requestData for the specified request Id;
   *
   * @param requestId request identifier
   * @return requestData for the specified request Id
   */
  public RequestData getRequestData( String requestId ) {
    return requestDataCache.get( requestId );
  }

  /**
   * Return a defensive copy of all request data being processed by the daemon
   *
   * @return defensive copy of all request data map
   */
  public Map<String, RequestData> getAllRequestData() {
    return new HashMap<>( requestDataCache );
  }
}
