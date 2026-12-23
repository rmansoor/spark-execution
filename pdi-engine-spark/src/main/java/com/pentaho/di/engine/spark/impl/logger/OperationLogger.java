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

package com.pentaho.di.engine.spark.impl.logger;

import io.reactivex.subjects.ReplaySubject;
import org.pentaho.di.engine.api.reporting.LogEntry;
import org.pentaho.di.engine.api.reporting.LogLevel;

import java.util.Date;
import java.util.Optional;

/**
 * Created by nbaker on 4/18/2017.
 */
public class OperationLogger extends AbstractLogger {

  private final ReplaySubject<LogEntry> loggingSubject;

  public OperationLogger( ReplaySubject<LogEntry> loggingSubject ) {
    this.loggingSubject = loggingSubject;
  }

  void create( LogLevel level, String message, Optional<Throwable> throwableOptional ) {
    LogEntry.LogEntryBuilder logEntryBuilder = new LogEntry.LogEntryBuilder().withMessage( message )
      .withLogLevel( level )
      .withTimestamp( new Date() );
    if ( throwableOptional.isPresent() ) {
      logEntryBuilder = logEntryBuilder.withThrowable( throwableOptional.get() );
    }
    loggingSubject.onNext( logEntryBuilder.build() );
  }
}
