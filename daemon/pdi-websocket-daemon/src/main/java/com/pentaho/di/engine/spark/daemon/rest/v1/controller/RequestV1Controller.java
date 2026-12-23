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

package com.pentaho.di.engine.spark.daemon.rest.v1.controller;

import com.pentaho.di.engine.spark.daemon.config.MessageLoader;
import com.pentaho.di.engine.spark.daemon.resourcemanager.ResourceManagerType;
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.CancelRequestException;
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.NoResourcesToCancelException;
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.SparkResourceManagerService;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.CancelV1Response;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.RequestInfo;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.SparkAppInfo;
import com.pentaho.di.engine.spark.daemon.session.RequestData;
import com.pentaho.di.engine.spark.daemon.session.SessionTracker;
import com.pentaho.di.engine.spark.daemon.session.SessionTrackerHistory;
import org.pentaho.di.engine.api.remote.StopMessage;
import static org.pentaho.di.engine.api.remote.StopMessage.Status.SESSION_KILLED;
import jakarta.websocket.EncodeException;
import jakarta.websocket.Session;
import org.apache.spark.launcher.SparkAppHandle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.Map;

/**
 * Controller for single-request operations (cancel).
 * <p>
 * Handles the active → history fallback lookup and delegates the actual cancellation
 * to the injected {@link SparkResourceManagerService}. Both the connected-client case
 * and the orphaned-job (history) case converge on the same service call; the difference
 * is only in where {@code appId} and {@code handle} come from.
 *
 * @author Hoth Team
 */
@Component
public class RequestV1Controller {

  private static final Logger LOG = LoggerFactory.getLogger( RequestV1Controller.class );
  private static final MessageLoader MESSAGE_LOADER = new MessageLoader( RequestV1Controller.class );

  private static final String MSG_CANCEL_ALREADY_REQUESTED  = "RequestV1Controller.CancelAlreadyRequested";
  private static final String MSG_NO_RESOURCES_ACTIVE       = "RequestV1Controller.NoResourcesActive";
  private static final String MSG_CANCEL_FAILED             = "RequestV1Controller.CancelFailed";
  private static final String MSG_NULL_STATE_K8S_RACE       = "RequestV1Controller.NullStateK8sRace";
  private static final String MSG_NO_RESOURCES_HISTORY      = "RequestV1Controller.NoResourcesHistory";
  private static final String MSG_POD_CLEANUP_FAILED        = "RequestV1Controller.PodCleanupFailed";
  private static final String MSG_NOTIFY_FAILED             = "RequestV1Controller.NotifyFailed";
  private static final String MSG_CANCEL_STOP_REASON        = "RequestV1Controller.CancelStopReason";

  private static final String SPARK_MASTER_KEY = "spark.master";

  @Autowired
  private SessionTracker sessionTracker;

  @Autowired
  private SessionTrackerHistory sessionTrackerHistory;

  @Autowired
  private SparkResourceManagerService sparkResourceManagerService;

  /**
   * Cancels a Spark job identified by its request UUID.
   * <p>
   * Lookup order:
   * <ol>
   *   <li>Active requests ({@link SessionTracker}) — job is still running and the PDI client
   *       WebSocket session may still be open.</li>
   *   <li>History ({@link SessionTrackerHistory}) — PDI client has disconnected abnormally;
   *       {@code removeRequest()} has already fired. State is kept live via
   *       {@code SparkAppInfoListener}. This is the primary real-world scenario.</li>
   * </ol>
   *
   * @param requestUUID the request UUID to cancel
   * @return a {@link CancelV1Response} describing the outcome
   */
  public CancelV1Response cancelRequest( String requestUUID ) {
    RequestData requestData = sessionTracker.getRequestData( requestUUID );
    if ( requestData != null ) {
      return cancelActiveRequest( requestUUID, requestData );
    }
    RequestInfo historical = sessionTrackerHistory.getRequestFromHistory( requestUUID );
    return historical != null
      ? cancelHistoricalRequest( requestUUID, historical )
      : CancelV1Response.notFound( requestUUID );
  }

  /**
   * Handles the cancel for a request that is still in the active {@link SessionTracker}.
   */
  private CancelV1Response cancelActiveRequest( String requestUUID, RequestData requestData ) {
    // Atomically mark cancelled. Returns true if this call was the first; false if already marked.
    // On K8s, SparkAppHandle.getState() is unreliable (SPARK-27426) so the flag is the reliable signal.
    if ( !requestData.markCancelRequested() ) {
      LOG.atInfo().log( MESSAGE_LOADER.get( MSG_CANCEL_ALREADY_REQUESTED, requestUUID ) );
      return CancelV1Response.alreadyTerminal( requestUUID, null, rmTypeFrom( requestData.getSparkConfig() ) );
    }

    SparkAppHandle handle = requestData.getSparkAppHandle();
    String appId = handle != null ? handle.getAppId() : null;
    SparkAppHandle.State handleState = handle != null ? handle.getState() : null;
    Session clientSession = requestData.getClientSession();
    ResourceManagerType rmType = rmTypeFrom( requestData.getSparkConfig() );

    // Cancel race condition (Window A): mark was set before reading the handle, so RequestServerEndpoint
    // will skip spark-submit if it hasn't fired yet. If both handle and appId are null, spark-submit
    // has definitely not run — return success directly (resource managers require a non-null handle
    // or appId and would throw IllegalStateException otherwise).
    if ( handle == null && appId == null ) {
      notifyClientSession( requestUUID, clientSession );
      return CancelV1Response.success( requestUUID, null, rmType );
    }

    // Terminal guard — on K8s this is a secondary check; the markCancelRequested() guard above is primary.
    if ( handleState != null && handleState.isFinal() ) {
      return CancelV1Response.alreadyTerminal( requestUUID, null, rmType );
    }

    try {
      sparkResourceManagerService.cancelRequest( requestUUID, appId, handle );
    } catch ( NoResourcesToCancelException e ) {
      // No K8s pods exist yet (pre-pod race). pendingCancels will delete them on arrival (Window B).
      LOG.atDebug().log( MESSAGE_LOADER.get( MSG_NO_RESOURCES_ACTIVE, requestUUID ) );
    } catch ( CancelRequestException e ) {
      LOG.atError().setCause( e ).log( MESSAGE_LOADER.get( MSG_CANCEL_FAILED, requestUUID ) );
      return CancelV1Response.error( requestUUID, e.getMessage(), rmType );
    }

    // Notify the PDI client WebSocket if still open.
    // Their onClose() will fire → removeRequest() → move to history.
    // Do NOT call removeRequest() here — the WebSocket lifecycle owns cleanup.
    notifyClientSession( requestUUID, clientSession );
    return CancelV1Response.success( requestUUID, appId, rmType );
  }

  /**
   * Handles the cancel for a request that has moved to {@link SessionTrackerHistory}
   * (orphaned job — PDI client WebSocket has already closed).
   * <p>
   * Always returns {@link CancelV1Response.StatusType#ALREADY_TERMINAL}: the job is finished from
   * the client's perspective regardless of whether straggler K8s pods were cleaned up.
   */
  private CancelV1Response cancelHistoricalRequest( String requestUUID, RequestInfo historical ) {
    SparkAppInfo sparkApp = historical.getSparkApp();
    String appId = sparkApp != null ? sparkApp.getAppId() : null;
    SparkAppInfo.State historicalState = sparkApp != null ? sparkApp.getState() : null;
    ResourceManagerType rmType = rmTypeFrom( historical.getSparkConfig() );

    // On K8s, the pod-phase event from KubernetesPodStatusListener may lose the race against the
    // WebSocket close that moves the job to history, leaving historicalState null. Treat as terminal.
    if ( historicalState == null ) {
      LOG.atInfo().log( MESSAGE_LOADER.get( MSG_NULL_STATE_K8S_RACE, requestUUID ) );
      return CancelV1Response.alreadyTerminal( requestUUID, null, rmType );
    }

    // Terminal guard: don't attempt cleanup if the job is already in a final state.
    if ( historicalState.getIsFinal() ) {
      return CancelV1Response.alreadyTerminal( requestUUID, historicalState, rmType );
    }

    // Non-terminal history state: attempt best-effort pod cleanup (e.g. straggler K8s executors).
    try {
      sparkResourceManagerService.cancelRequest( requestUUID, appId, null );
    } catch ( NoResourcesToCancelException e ) {
      LOG.atDebug().log( MESSAGE_LOADER.get( MSG_NO_RESOURCES_HISTORY, requestUUID ) );
    } catch ( CancelRequestException e ) {
      // Best-effort cleanup only — the job is done from the client's perspective regardless.
      LOG.atWarn().setCause( e ).log( MESSAGE_LOADER.get( MSG_POD_CLEANUP_FAILED, requestUUID ) );
    }

    return CancelV1Response.alreadyTerminal( requestUUID, historicalState, rmType );
  }

  /** Resolves the {@link ResourceManagerType} from a spark config map. */
  private ResourceManagerType rmTypeFrom( Map<String, String> sparkConfig ) {
    return ResourceManagerType.fromSparkMaster(
      sparkConfig != null ? sparkConfig.get( SPARK_MASTER_KEY ) : null );
  }

  /**
   * Sends a {@link StopMessage} to the PDI client WebSocket session if it is still open.
   * Failures are logged as warnings and do not propagate — the cancel proceeds regardless.
   */
  private void notifyClientSession( String requestUUID, Session clientSession ) {
    if ( clientSession == null || !clientSession.isOpen() ) {
      return;
    }
    try {
      clientSession.getBasicRemote().sendObject( new StopMessage( MESSAGE_LOADER.get( MSG_CANCEL_STOP_REASON ), SESSION_KILLED ) );
    } catch ( IOException | EncodeException e ) {
      LOG.atWarn().setCause( e ).log( MESSAGE_LOADER.get( MSG_NOTIFY_FAILED, requestUUID ) );
    }
  }
}
