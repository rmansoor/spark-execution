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

import com.pentaho.di.engine.spark.daemon.spark.SparkConfigGenerator;
import jakarta.websocket.CloseReason;
import org.apache.spark.launcher.SparkAppHandle;
import org.pentaho.di.engine.api.remote.ExecutionRequest;

import jakarta.websocket.Session;

import java.io.Serializable;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * This class data allows the daemon server to manipulate the information
 * to send request to the driver, receive the events from the driver and return them to the client
 * <ul>
 *   <li>requestID, request identifier</li>
 *   <li>userID, identifier of the requesting user</li>
 *   <li>clientSession, Websocket connection between the client and the daemon</li>
 *   <li>driverSession, Websocket connection between the driver and the daemon</li>
 *   <li>executionRequest, request data</li>
 * </ul>
 *
 * @author fcamara
 */
public class RequestData implements Serializable {

  private static final String SPARK_APP_HANDLE_KEY = "sparkAppHandle";
  private static final String CLIENT_CLOSE_REASON_KEY = "clientCloseReason";
  private static final String STOP_REASON_KEY = "stopReason";
  private static final String STOP_STATUS_KEY = "stopStatus";
  private static final String ERROR_MESSAGE_KEY = "errorMessage";

  private String requestID;
  private String userID;
  private transient Session clientSession;
  private transient Session driverSession;
  private ExecutionRequest executionRequest;
  private boolean reuseSparkContext;
  private transient Path confDir;

  // Used for logging to the end user
  private transient Map<String, SparkConfigGenerator.ConfigSetter> configSetterMap = new ConcurrentHashMap<>();

  //spark connection properties
  private int driverCores = 1;
  private String driverMemory;
  private String executorMemory;

  private transient Map<String, Object> properties = new ConcurrentHashMap<>();
  private transient Map<String, String> sparkConfig = new ConcurrentHashMap<>();

  /**
   * Set to {@code true} when a cancel has been requested for this job.
   * Checked before {@code spark-submit} is invoked so that a cancel race condition (Window A:
   * cancel arrived after request registration but before spark-submit fired) can abort the
   * submit entirely rather than no-oping.
   */
  private final AtomicBoolean cancelRequested = new AtomicBoolean( false );


  public String getRequestID() {
    return requestID;
  }

  public String getUserID() {
    return userID;
  }

  public Session getClientSession() {
    return clientSession;
  }

  public Session getDriverSession() {
    return driverSession;
  }

  public void setDriverSession( Session driverSession ) {
    this.driverSession = driverSession;
  }

  public boolean isReuseSparkContext() {
    return reuseSparkContext;
  }

  public ExecutionRequest getExecutionRequest() {
    return executionRequest;
  }

  public int getCores() {
    return driverCores;
  }

  public String getDriverMemory() {
    return driverMemory;
  }

  public String getExecutorMemory() {
    return executorMemory;
  }

  public Path getConfDir() {
    return confDir;
  }

  public void setConfDir( Path confDir ) {
    this.confDir = confDir;
  }

  public Map<String, SparkConfigGenerator.ConfigSetter> getConfigSetterMap() {
    return configSetterMap;
  }

  public Map<String, Object> getProperties() {
    return properties;
  }

  public void setProperties( Map<String, Object> properties ) {
    this.properties = properties;
  }

  public SparkAppHandle getSparkAppHandle() {
    return (SparkAppHandle) properties.get( SPARK_APP_HANDLE_KEY );
  }

  public void setSparkAppHandle( SparkAppHandle sparkAppHandle ) {
    properties.put( SPARK_APP_HANDLE_KEY, sparkAppHandle );
  }

  public CloseReason getClientCloseReason() {
    return (CloseReason) properties.get( CLIENT_CLOSE_REASON_KEY );
  }

  public void setClientCloseReason( CloseReason reason ) {
    properties.put( CLIENT_CLOSE_REASON_KEY, reason );
  }

  public String getStopReason() {
    return (String) properties.get( STOP_REASON_KEY );
  }

  public void setStopReason( String stopReason ) {
    properties.put( STOP_REASON_KEY, stopReason );
  }

  public String getStopStatus() {
    return (String) properties.get( STOP_STATUS_KEY );
  }

  public void setStopStatus( String stopStatus ) {
    properties.put( STOP_STATUS_KEY, stopStatus );
  }

  public String getErrorMessage() {
    return (String) properties.get( ERROR_MESSAGE_KEY );
  }

  public void setErrorMessage( String errorMessage ) {
    properties.put( ERROR_MESSAGE_KEY, errorMessage );
  }

  public Map<String, String> getSparkConfig() {
    return sparkConfig;
  }

  /**
   * Returns {@code true} if a cancel has been requested for this job.
   * The value is set atomically by {@link #markCancelRequested()}.
   */
  public boolean isCancelRequested() {
    return cancelRequested.get();
  }

  /**
   * Atomically marks this request as cancelled.
   * Uses compare-and-set to eliminate the check-then-act race between concurrent cancel requests.
   *
   * @return {@code true} if this call was the first to mark the request cancelled (caller should
   *         proceed with the cancel); {@code false} if it was already marked (caller should treat
   *         this as a duplicate and return {@code ALREADY_TERMINAL})
   */
  public boolean markCancelRequested() {
    return cancelRequested.compareAndSet( false, true );
  }

  /**
   * Builder for constructing RequestData instances with a fluent API
   */
  public static class Builder {
    private String requestID;
    private String userID;
    private Session clientSession;
    private Session driverSession;
    private ExecutionRequest executionRequest;
    private boolean reuseSparkContext;
    private Path confDir;
    private Map<String, SparkConfigGenerator.ConfigSetter> configSetterMap = new ConcurrentHashMap<>();
    private int driverCores = 1;
    private String driverMemory;
    private String executorMemory;
    private Map<String, Object> properties = new ConcurrentHashMap<>();
    private Map<String, String> sparkConfig = new ConcurrentHashMap<>();

    /**
     * Set the request ID
     */
    public Builder withRequestID( String requestID ) {
      this.requestID = requestID;
      return this;
    }

    /**
     * Set the user ID
     */
    public Builder withUserID( String userID ) {
      this.userID = userID;
      return this;
    }

    /**
     * Set the client session
     */
    public Builder withClientSession( Session clientSession ) {
      this.clientSession = clientSession;
      return this;
    }

    /**
     * Set the driver session
     */
    public Builder withDriverSession( Session driverSession ) {
      this.driverSession = driverSession;
      return this;
    }

    /**
     * Set the execution request
     */
    public Builder withExecutionRequest( ExecutionRequest executionRequest ) {
      this.executionRequest = executionRequest;
      return this;
    }

    /**
     * Set whether to reuse spark context
     */
    public Builder withReuseSparkContext( boolean reuseSparkContext ) {
      this.reuseSparkContext = reuseSparkContext;
      return this;
    }

    /**
     * Set the configuration directory
     */
    public Builder withConfDir( Path confDir ) {
      this.confDir = confDir;
      return this;
    }

    /**
     * Set the config setter map
     */
    public Builder withConfigSetterMap( Map<String, SparkConfigGenerator.ConfigSetter> configSetterMap ) {
      this.configSetterMap = configSetterMap;
      return this;
    }

    /**
     * Set the driver cores
     */
    public Builder withDriverCores( int driverCores ) {
      this.driverCores = driverCores;
      return this;
    }

    /**
     * Set the driver memory
     */
    public Builder withDriverMemory( String driverMemory ) {
      this.driverMemory = driverMemory;
      return this;
    }

    /**
     * Set the executor memory
     */
    public Builder withExecutorMemory( String executorMemory ) {
      this.executorMemory = executorMemory;
      return this;
    }

    /**
     * Set properties
     */
    public Builder withProperties( Map<String, Object> properties ) {
      this.properties = properties;
      return this;
    }

    /**
     * Set spark configuration
     */
    public Builder withSparkConfig( Map<String, String> sparkConfig ) {
      this.sparkConfig = sparkConfig;
      return this;
    }

    /**
     * Build the RequestData instance
     */
    public RequestData build() {
      RequestData requestData = new RequestData();
      requestData.requestID = this.requestID;
      requestData.userID = this.userID;
      requestData.clientSession = this.clientSession;
      requestData.driverSession = this.driverSession;
      requestData.executionRequest = this.executionRequest;
      requestData.reuseSparkContext = this.reuseSparkContext;
      requestData.confDir = this.confDir;
      requestData.configSetterMap = this.configSetterMap;
      requestData.driverCores = this.driverCores;
      requestData.driverMemory = this.driverMemory;
      requestData.executorMemory = this.executorMemory;
      requestData.properties = this.properties;
      requestData.sparkConfig = this.sparkConfig;
      return requestData;
    }
  }

  /**
   * Private constructor for Builder use
   */
  private RequestData() {
  }
}
