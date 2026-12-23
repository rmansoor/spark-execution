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

package com.pentaho.di.engine.spark.impl.listeners;

import com.google.common.annotations.VisibleForTesting;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.CustomCollectionAccumulator;
import org.pentaho.di.core.logging.KettleLoggingEvent;
import org.pentaho.di.core.logging.KettleLoggingEventListener;
import org.pentaho.di.core.logging.LogMessageInterface;
import org.pentaho.di.engine.api.reporting.LogEntry;

import java.util.Date;
import java.util.HashMap;
import java.util.Map;

import static com.pentaho.di.engine.spark.util.Util.LEVEL_MAP;

/**
 * Created by nbaker on 4/3/17.
 */
public class LoggingToAccumAdapter implements KettleLoggingEventListener {
  private Map<String, CustomCollectionAccumulator<LogEntry>> accumulators = new HashMap<>();
  private String channelId = null;

  public LoggingToAccumAdapter() {

  }

  public LoggingToAccumAdapter( String channelId ) {
    this.channelId = channelId;
  }

  @Override public void eventAdded( KettleLoggingEvent kle ) {
    if ( accumulators.isEmpty() ) {
      return;
    }

    LogMessageInterface message = (LogMessageInterface) kle.getMessage();
    String msgChannelId = message.getLogChannelId();
    boolean process = this.channelId != null && this.channelId.equals( msgChannelId );
    if ( !process ) {
      return;
    }

    org.pentaho.di.core.logging.LogLevel logLevel = kle.getLevel();
    long timeStamp = kle.getTimeStamp();
    String subject = message.getSubject();

    CustomCollectionAccumulator<LogEntry> accumulator = null;
    // If the subject is not found in this listener then this is not the correct one.
    // A different listener will handle this event
    // Only add to the transformation accumulator if the subject is empty or null. This means that
    // duplication can happen to this cases where the a kettle step logs messages without the subject.
    if ( subject == null || subject.isEmpty() ) {
      accumulator = accumulators.get( SparkEngineContext.TRANS_LOGGING_ACCUM );
    } else {
      accumulator = accumulators.get( subject );
    }

    if ( accumulator != null ) {
      accumulator.add( new LogEntry.LogEntryBuilder().withMessage( message.getMessage() )
        .withLogLevel( LEVEL_MAP.inverse().get( logLevel ) )
        .withTimestamp( new Date( timeStamp ) ).build() );
    }
  }

  public void addTransLoggingAccumulator( CustomCollectionAccumulator<LogEntry> accumulator ) {
    accumulators.put( SparkEngineContext.TRANS_LOGGING_ACCUM, accumulator );
  }

  public void addAccumulator( String operationID, CustomCollectionAccumulator<LogEntry> accumulator ) {
    accumulators.put( operationID, accumulator );
  }

  public CustomCollectionAccumulator<LogEntry> getTransLoggingAccumulator() {
    return accumulators.get( SparkEngineContext.TRANS_LOGGING_ACCUM );
  }

  public CustomCollectionAccumulator<LogEntry> getAccumulator( String operationID ) {
    return accumulators.get( operationID );
  }

  public Map<String, CustomCollectionAccumulator<LogEntry>> getAccumulators() {
    return accumulators;
  }

  @VisibleForTesting
  public void cleanAccumulators() {
    accumulators.clear();
  }
}
