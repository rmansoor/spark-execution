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

package com.pentaho.di.engine.spark.trans.websocket;

import org.pentaho.di.engine.api.events.DataEvent;
import org.pentaho.di.engine.api.events.ErrorEvent;
import org.pentaho.di.engine.api.events.LogEvent;
import org.pentaho.di.engine.api.events.MetricsEvent;
import org.pentaho.di.engine.api.events.StatusEvent;
import org.pentaho.di.engine.api.model.ModelType;
import org.pentaho.di.engine.api.remote.RemoteSource;
import org.pentaho.di.engine.api.remote.StopMessage;

public class Util {

  private static final LogEvent TRANSFORMATION_LOG = new LogEvent( new RemoteSource( ModelType.TRANSFORMATION ), null );
  private static final StatusEvent TRANSFORMATION_STATUS =
    new StatusEvent( new RemoteSource( ModelType.TRANSFORMATION ), null );
  private static final ErrorEvent TRANSFORMATION_ERROR =
    new ErrorEvent( new RemoteSource( ModelType.TRANSFORMATION ), null );
  private static final StopMessage STOP_MESSAGE = new StopMessage( "" );

  public static LogEvent getTransformationLogEvent() {
    return TRANSFORMATION_LOG;
  }

  public static StatusEvent getTransformationStatusEvent() {
    return TRANSFORMATION_STATUS;
  }

  public static ErrorEvent getTransformationErrorEvent() {
    return TRANSFORMATION_ERROR;
  }

  public static StopMessage getStopMessage() {
    return STOP_MESSAGE;
  }

  public static LogEvent getOperationLogEvent( String operationID ) {
    return new LogEvent( new RemoteSource( ModelType.OPERATION, operationID ), null );
  }

  public static StatusEvent getOperationStatusEvent( String operationID ) {
    return new StatusEvent( new RemoteSource( ModelType.OPERATION, operationID ), null );
  }

  public static DataEvent getOperationRowEvent( String operationID ) {
    return new DataEvent( new RemoteSource( ModelType.OPERATION, operationID ), null );
  }

  public static MetricsEvent getMetricEvents( String operationID ) {
    return new MetricsEvent( new RemoteSource( ModelType.OPERATION, operationID ), null );
  }
}
