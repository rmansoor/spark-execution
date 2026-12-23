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

import jakarta.websocket.Session;

/**
 * This class corresponds to one Spark Context created at the driver side, Driver session.
 * The Driver Session is composed by
 * <ul>
 *   <li>Websocket connection between the driver and the daemon</li>
 *   <li>and driver sessions attributes: core number, driver memory and executor memory</li>
 * </ul>
 *
 * <p>We keep track of the driver sessions so we can send future execution requests if the request
 * is made by the same user and the same driver session attributes</p>
 *
 * @author fcamara
 */

public class DriverSession {
  private Session websocketDriverSession;
  private String sessionID;
  private boolean reuseSession;

  //spark connection properties
  private String driverMemory;
  private String executorMemory;

  public DriverSession( Session websocketDriverSession, RequestData requestData ) {
    this.sessionID = websocketDriverSession.getId();
    this.websocketDriverSession = websocketDriverSession;
    this.reuseSession = requestData.isReuseSparkContext();
    this.driverMemory = requestData.getDriverMemory();
    this.executorMemory = requestData.getExecutorMemory();
  }

  public String getSessionID() {
    return sessionID;
  }

  public Session getWebsocketDriverSession() {
    return websocketDriverSession;
  }

  public String getDriverMemory() {
    return driverMemory;
  }

  public String getExecutorMemory() {
    return executorMemory;
  }

  public boolean canReuseThisSession() {
    return reuseSession;
  }
}
