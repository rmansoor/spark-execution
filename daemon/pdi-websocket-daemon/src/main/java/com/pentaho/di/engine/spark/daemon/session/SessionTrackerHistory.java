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

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.RemovalListener;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.RequestInfo;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.SparkAppInfo;
import com.pentaho.di.engine.spark.daemon.rest.v1.converter.RequestInfoConverter;
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.SparkResourceManagerService;
import org.apache.spark.launcher.SparkAppHandle;
import org.pentaho.di.i18n.BaseMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * This singleton class keeps track of removed requests in a time-based cache.
 * Entries are automatically expired after a configurable time period using Google Guava's CacheBuilder.
 * <p>This is useful for maintaining a history of recently completed requests that may be queried
 * or used for cleanup operations.</p>
 *
 * @author fcamara
 */
@Component
public class SessionTrackerHistory {
  private static final Class<?> PKG = SessionTrackerHistory.class;
  private static final Logger LOG = LoggerFactory.getLogger( SessionTrackerHistory.class );
  private static final String ADDING_REQUEST_TO_HISTORY = "SessionTrackerHistory.AddingRequestToHistory";

  private final Cache<String, RequestInfo> requestsInfoCache;
  private final long expirationTime;
  private final TimeUnit expirationTimeUnit;

  @Autowired
  private RequestInfoConverter requestInfoConverter;

  @Autowired
  private SparkResourceManagerService sparkResourceManagerService;

  /**
   * Creates a SessionTrackerHistory with a default expiration time of 5 minutes.
   */
  public SessionTrackerHistory() {
    this( 5, TimeUnit.MINUTES );
  }

  /**
   * Creates a SessionTrackerHistory with a configurable expiration time.
   *
   * @param expirationTime the amount of time before entries expire
   * @param expirationTimeUnit the unit of time for expiration
   */
  public SessionTrackerHistory( long expirationTime, TimeUnit expirationTimeUnit ) {
    this.expirationTime = expirationTime;
    this.expirationTimeUnit = expirationTimeUnit;
    this.requestsInfoCache = CacheBuilder.newBuilder()
      .expireAfterWrite( expirationTime, expirationTimeUnit )
      .removalListener( (RemovalListener<String, RequestInfo>) notification -> {
        // When a request expires from cache, cleanup any resource-manager-specific state
        // (e.g., Kubernetes SparkAppInfo held by KubernetesSparkResourceManagerService)
        String requestId = notification.getKey();
        if ( requestId != null && sparkResourceManagerService != null ) {
          sparkResourceManagerService.cleanupRequest( requestId );
          LOG.atDebug().log( "Cleaned up request '{}' from resource manager on cache expiration", requestId );
        }
      } )
      .build();
  }

  /**
   * Creates a SessionTrackerHistory with a configurable expiration time and RequestInfoConverter.
   * This constructor is useful for testing where the converter needs to be explicitly provided.
   *
   * @param expirationTime the amount of time before entries expire
   * @param expirationTimeUnit the unit of time for expiration
   * @param requestInfoConverter the converter to use for converting RequestData to RequestInfo
   * @param sparkResourceManagerService the resource manager service for listener management
   */
  public SessionTrackerHistory( long expirationTime, TimeUnit expirationTimeUnit,
                                RequestInfoConverter requestInfoConverter,
                                SparkResourceManagerService sparkResourceManagerService ) {
    this( expirationTime, expirationTimeUnit );
    this.requestInfoConverter = requestInfoConverter;
    this.sparkResourceManagerService = sparkResourceManagerService;
  }

  /**
   * Adds a request to the history cache.
   * The entry will automatically expire after the configured time period.
   * Creates a RequestsInfo instance from the RequestData using the converter
   * to enable serialization and prevent external modifications.
   * Also attaches a SparkAppInfoListener to keep the SparkAppInfo synchronized with the app handle.
   *
   * @param requestId the request identifier
   * @param requestData the request data to store in history
   */
  public void addRequestToHistory( String requestId, RequestData requestData ) {
    if ( requestId != null && requestData != null ) {
      LOG.debug( BaseMessages.getString( PKG, ADDING_REQUEST_TO_HISTORY, requestId, expirationTime, expirationTimeUnit ) );
      RequestInfo requestInfo = requestInfoConverter.toRequestsInfo( requestData );
      if ( requestInfo != null ) {
        SparkAppHandle sparkAppHandle = requestData.getSparkAppHandle();
        // Only register a SparkAppInfoListener if the resource manager hasn't already done so
        // (e.g. Kubernetes registers a KubernetesSparkAppInfoListener during postSparkLaunch).
        // If sparkResourceManagerService is null (no Spring injection), default to treating listener as "not registered"
        // so that we attach our own listener. This ensures reliable SparkAppInfo updates for non-Kubernetes deployments.
        boolean listenerRegistered = sparkResourceManagerService != null 
          && sparkResourceManagerService.isListenerAlreadyRegistered( requestData );
        if ( sparkAppHandle != null && requestInfo.getSparkApp() != null && !listenerRegistered ) {
          sparkAppHandle.addListener( new SparkAppInfo.SparkAppInfoListener( requestInfo.getSparkApp() ) );
        }
        requestsInfoCache.put( requestId, requestInfo );
      }
    }
  }

  /**
   * Retrieves a request from the history cache.
   *
   * @param requestId the request identifier
   * @return the request info if found and not expired, null otherwise
   */
  public RequestInfo getRequestFromHistory( String requestId ) {
    if ( requestId == null ) {
      return null;
    }
    return requestsInfoCache.getIfPresent( requestId );
  }

  /**
   * Checks if a request exists in the history cache.
   *
   * @param requestId the request identifier
   * @return true if the request exists and has not expired, false otherwise
   */
  public boolean containsRequest( String requestId ) {
    return getRequestFromHistory( requestId ) != null;
  }

  /**
   * Returns the total number of entries currently in the history cache.
   *
   * @return the number of entries in the cache
   */
  public long getTotalHistorySize() {
    return requestsInfoCache.size();
  }

  /**
   * Manually removes a request from the history cache. Cleanup is handled by the cache removal listener.
   *
   * @param requestId the request identifier to remove
   */
  public void removeRequestFromHistory( String requestId ) {
    if ( requestId != null ) {
      requestsInfoCache.invalidate( requestId );
    }
  }

  /**
   * Returns all entries currently in the history cache as a Map.
   *
   * @return a map of all request IDs to their RequestsInfo, or an empty map if cache is empty
   */
  public Map<String, RequestInfo> getAllRequestData() {
    return requestsInfoCache.asMap();
  }

  /**
   * Clears all entries from the history cache.
   */
  public void clearHistory() {
    requestsInfoCache.invalidateAll();
  }
}

