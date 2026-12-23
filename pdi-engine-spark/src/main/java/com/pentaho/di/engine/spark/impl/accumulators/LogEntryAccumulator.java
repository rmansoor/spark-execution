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

package com.pentaho.di.engine.spark.impl.accumulators;

import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.listeners.LoggingToAccumAdapter;
import io.reactivex.subjects.Subject;
import org.apache.spark.api.java.JavaSparkContext;
import org.pentaho.di.engine.api.reporting.LogEntry;
import org.pentaho.di.i18n.BaseMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;

/**
 * Created by fcamara on 6/11/2017.
 */
public class LogEntryAccumulator implements Serializable {
  private static final long serialVersionUID = 5176168312302301287L;
  private static final Class<?> PKG = LogEntryAccumulator.class;
  //messages
  private static final String REGISTERING_LOG_ENTRY_ACCUMULATOR = "LogEntryAccumulator.RegisteringLogEntryAccumulator";
  private static final String LOGGING_ACCUMULATOR_HAS_VALUES = "LogEntryAccumulator.LoggingAccumulatorHasValues";
  private static final String LOGGING_ACCUMULATOR_RESET = "LogEntryAccumulator.LoggingAccumulatorReset";
  private static Logger logger = LoggerFactory.getLogger( LogEntryAccumulator.class );
  private final CustomCollectionAccumulator<LogEntry> accumulator;
  private final Subject<LogEntry> loggingSubject;
  private final String operationId;

  private LogEntryAccumulator( JavaSparkContext javaSparkContext, Subject<LogEntry> loggingSubject,
                               String operationId, LoggingToAccumAdapter loggingToAccumAdapter ) {
    this.accumulator = new CustomCollectionAccumulator<>();
    this.loggingSubject = loggingSubject;
    this.operationId = operationId;

    // Register the Logging Accumulator
    javaSparkContext.sc().register( accumulator );
    logger.debug( BaseMessages.getString( PKG, REGISTERING_LOG_ENTRY_ACCUMULATOR, operationId, accumulator.id() ) );
    // Add to the adapter responsible for receiving log events and add to correspondent accumulator
    loggingToAccumAdapter.addAccumulator( operationId, accumulator );
  }

  public static LogEntryAccumulator getTransformationLogging( JavaSparkContext javaSparkContext,
                                                              Subject<LogEntry> loggingSubject,
                                                              LoggingToAccumAdapter loggingToAccumAdapter ) {
    return new LogEntryAccumulator( javaSparkContext, loggingSubject, SparkEngineContext.TRANS_LOGGING_ACCUM,
      loggingToAccumAdapter );
  }

  public static LogEntryAccumulator getOperationLogging( JavaSparkContext javaSparkContext,
                                                         Subject<LogEntry> loggingSubject,
                                                         LoggingToAccumAdapter loggingToAccumAdapter,
                                                         String operationId ) {
    return new LogEntryAccumulator( javaSparkContext, loggingSubject, operationId, loggingToAccumAdapter );
  }

  public static void updateLogs( String operationId, CustomCollectionAccumulator<LogEntry> accumulator,
                                 Subject<LogEntry> loggingSubject ) {
    if ( accumulator != null && accumulator.value().size() > 0 ) {
      logger
        .debug(
          BaseMessages.getString( PKG, LOGGING_ACCUMULATOR_HAS_VALUES, accumulator.value().size(), operationId ) );
      synchronized ( accumulator ) {
        CustomCollectionAccumulator<LogEntry> accumCopy = accumulator.copyReset();

        accumCopy.value().forEach( loggingSubject::onNext );
        logger.debug(
          BaseMessages.getString( PKG, LOGGING_ACCUMULATOR_RESET, accumulator.value().size(), operationId ) );
      }
    }
  }

  public CustomCollectionAccumulator<LogEntry> getAccumulator() {
    return accumulator;
  }

  public String getOperationId() {
    return operationId;
  }

  public void updateLogs() {
    updateLogs( operationId, accumulator, loggingSubject );
  }
}
