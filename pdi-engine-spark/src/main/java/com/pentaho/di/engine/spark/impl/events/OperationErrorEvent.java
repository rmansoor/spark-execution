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

package com.pentaho.di.engine.spark.impl.events;

import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.scheduler.SparkListenerEvent;

/**
 * Created by fcamara on 05-05-2017.
 */
public class OperationErrorEvent implements SparkListenerEvent {
  private String operation;
  private Throwable throwable;
  private String message;

  public OperationErrorEvent( String operation, Throwable throwable ) {
    this.operation = operation;
    this.message = null;
    this.throwable = throwable;
  }

  public OperationErrorEvent( String operation, String message ) {
    this.operation = operation;
    this.message = message;
    this.throwable = null;
  }

  public OperationErrorEvent( String operation, String message, Throwable throwable ) {
    this.operation = operation;
    this.message = message;
    this.throwable = throwable;
  }

  public static void sendEvent( JavaSparkContext sparkContext, String sparkOperationUUID, String message ) {
    sparkContext.sc().listenerBus().post( new OperationErrorEvent( sparkOperationUUID, message ) );
  }

  public static void sendEvent( JavaSparkContext sparkContext, String sparkOperationUUID, Throwable throwable ) {
    sparkContext.sc().listenerBus().post( new OperationErrorEvent( sparkOperationUUID, throwable ) );
  }

  public static void sendEvent( JavaSparkContext sparkContext, String sparkOperationUUID, String message,
                                Throwable throwable ) {
    sparkContext.sc().listenerBus().post( new OperationErrorEvent( sparkOperationUUID, message, throwable ) );
  }

  public String getOperation() {
    return operation;
  }

  public String getMessage() {
    return message;
  }

  public Throwable getThrowable() {
    return throwable;
  }

  @Override public boolean logEvent() {
    return true;
  }
}
