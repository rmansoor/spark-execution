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

import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.listeners.LoggingToAccumAdapter;
import io.reactivex.subjects.Subject;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.engine.api.reporting.LogEntry;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Created by fcamara on 6/14/2017.
 */
@RunWith( MockitoJUnitRunner.class ) public class LogEntryAccumulatorTest extends BaseSparkTest {

  @Mock private Subject<LogEntry> loggingSubject;
  @Mock private LogEntry logEntry;
  @Mock private LoggingToAccumAdapter logAdapter;

  @Test
  public void testOperationLogName() {
    LogEntryAccumulator logEntryAccumulator =
      LogEntryAccumulator.getOperationLogging( this.javaSparkContext, loggingSubject, logAdapter, "OperationId" );

    assertEquals( "OperationId", logEntryAccumulator.getOperationId() );
  }

  @Test
  public void testTransformationLogName() {
    LogEntryAccumulator logEntryAccumulator =
      LogEntryAccumulator.getTransformationLogging( this.javaSparkContext, loggingSubject, logAdapter );

    assertEquals( SparkEngineContext.TRANS_LOGGING_ACCUM, logEntryAccumulator.getOperationId() );
  }

  @Test
  public void testUpdateLog() {
    LogEntryAccumulator logEntryAccumulator =
      LogEntryAccumulator.getTransformationLogging( this.javaSparkContext, loggingSubject, logAdapter );

    logEntryAccumulator.getAccumulator().add( logEntry );
    logEntryAccumulator.updateLogs();

    verify( loggingSubject ).onNext( logEntry );
  }

  @Test
  public void testUpdateNoLogEntry() {
    LogEntryAccumulator logEntryAccumulator =
      LogEntryAccumulator.getTransformationLogging( this.javaSparkContext, loggingSubject, logAdapter );
    logEntryAccumulator.updateLogs();

    verify( loggingSubject, times( 0 ) ).onNext( any() );
  }

}
