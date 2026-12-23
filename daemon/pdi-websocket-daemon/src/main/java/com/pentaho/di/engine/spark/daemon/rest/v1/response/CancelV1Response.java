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

import com.pentaho.di.engine.spark.daemon.resourcemanager.ResourceManagerType;
import com.pentaho.di.engine.spark.daemon.rest.v1.V1ApiConstants;
import java.util.Locale;

/**
 * Response DTO for cancel request operations.
 * Automatically serialized to JSON by Spring/Jackson.
 *
 * @author Hoth Team
 */
public class CancelV1Response {

  /**
   * Machine-readable status discriminator — lets callers branch on outcome without
   * inspecting the human-readable {@code message} string.
   */
  public enum StatusType {
    /** The cancel request was accepted and the job has been signalled to stop. */
    SUCCESS,

    /** No active or recent request matched the supplied UUID. */
    NOT_FOUND,

    /**
     * The job had already reached a terminal state (finished, failed, or killed) before or at
     * the time the cancel arrived; no action was taken.
     * <p>
     * This covers two distinct scenarios that are both harmless:
     * <ul>
     *   <li>A duplicate cancel arrives for an in-flight job whose cancel flag was already set
     *       by a prior call (the first call initiated the cancel).</li>
     *   <li>A cancel arrives for a job that has already completed or been killed.</li>
     * </ul>
     */
    ALREADY_TERMINAL,

    /** The cancel could not be completed due to an unexpected server-side error. */
    ERROR
  }

  private boolean success;
  private StatusType statusType;
  private String requestUUID;
  private String message;
  private SparkAppInfo sparkApp;
  private String resourceManager;

  /**
   * Default constructor for serialization/deserialization.
   */
  public CancelV1Response() {
    // Required for Jackson deserialization; all fields are populated via static factory methods in production use.
  }

  // ---------------------------------------------------------------------------
  // Static factory methods
  // ---------------------------------------------------------------------------

  /**
   * Creates a successful cancel response.
   *
   * @param requestUUID the request UUID that was cancelled
   * @param appId       the Spark application ID, may be null (e.g. on K8s)
   * @param rmType      the resource manager type that performed the cancel
   * @return a success response
   */
  public static CancelV1Response success( String requestUUID, String appId, ResourceManagerType rmType ) {
    CancelV1Response r = new CancelV1Response();
    r.success = true;
    r.statusType = StatusType.SUCCESS;
    r.requestUUID = requestUUID;
    r.message = "Cancel request submitted successfully";
    r.sparkApp = appId != null ? new SparkAppInfo( appId, (SparkAppInfo.State) null ) : null;
    r.resourceManager = rmType != null ? rmType.name().toLowerCase( Locale.ROOT ) : null;
    return r;
  }

  /**
   * Creates a not-found response.
   *
   * @param requestUUID the request UUID that was not found
   * @return a not-found response
   */
  public static CancelV1Response notFound( String requestUUID ) {
    CancelV1Response r = new CancelV1Response();
    r.success = false;
    r.statusType = StatusType.NOT_FOUND;
    r.requestUUID = requestUUID;
    r.message = "Request UUID not found in active requests or recent history";
    return r;
  }

  /**
   * Creates an already-terminal response.
   *
   * @param requestUUID the request UUID
   * @param state       the terminal state the job is already in
   * @param rmType      the resource manager type
   * @return an already-terminal response
   */
  public static CancelV1Response alreadyTerminal( String requestUUID, SparkAppInfo.State state,
                                                   ResourceManagerType rmType ) {
    CancelV1Response r = new CancelV1Response();
    r.success = false;
    r.statusType = StatusType.ALREADY_TERMINAL;
    r.requestUUID = requestUUID;
    r.message = "Request is already in a terminal state"
      + ( state != null ? ": " + state.getName() : "" );
    r.sparkApp = state != null ? new SparkAppInfo( null, state ) : null;
    r.resourceManager = rmType != null ? rmType.name().toLowerCase( Locale.ROOT ) : null;
    return r;
  }

  /**
   * Creates an error response.
   *
   * @param requestUUID the request UUID
   * @param errorMessage the error detail
   * @param rmType      the resource manager type
   * @return an error response
   */
  public static CancelV1Response error( String requestUUID, String errorMessage,
                                        ResourceManagerType rmType ) {
    CancelV1Response r = new CancelV1Response();
    r.success = false;
    r.statusType = StatusType.ERROR;
    r.requestUUID = requestUUID;
    r.message = "Cancel failed: " + errorMessage;
    r.resourceManager = rmType != null ? rmType.name().toLowerCase( Locale.ROOT ) : null;
    return r;
  }

  // ---------------------------------------------------------------------------
  // Getters / Setters
  // ---------------------------------------------------------------------------

  public boolean isSuccess() {
    return success;
  }

  public void setSuccess( boolean success ) {
    this.success = success;
  }

  public StatusType getStatusType() {
    return statusType;
  }

  public void setStatusType( StatusType statusType ) {
    this.statusType = statusType;
  }

  public String getRequestUUID() {
    return requestUUID;
  }

  public void setRequestUUID( String requestUUID ) {
    this.requestUUID = requestUUID;
  }

  public String getMessage() {
    return message;
  }

  public void setMessage( String message ) {
    this.message = message;
  }

  public SparkAppInfo getSparkApp() {
    return sparkApp;
  }

  public void setSparkApp( SparkAppInfo sparkApp ) {
    this.sparkApp = sparkApp;
  }

  public String getResourceManager() {
    return resourceManager;
  }

  public void setResourceManager( String resourceManager ) {
    this.resourceManager = resourceManager;
  }

  public String getVersion() {
    return V1ApiConstants.VERSION;
  }

}
