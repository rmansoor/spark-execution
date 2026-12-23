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

import com.pentaho.di.engine.spark.impl.accumulators.LogEntryAccumulator;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Created by nbaker on 4/17/2017.
 */
@RunWith( MockitoJUnitRunner.class ) public class LoggingAccumSparkListenerTest {

  @Mock private LogEntryAccumulator logEntryAccumulator;

  @Before
  public void before() {
  }

  @Test
  public void onJobStart() throws Exception {
    LoggingAccumSparkListener accumSparkListener = new LoggingAccumSparkListener( logEntryAccumulator );
    accumSparkListener.onJobStart( null );
    verify( logEntryAccumulator, times( 1 ) ).updateLogs();
  }

  @Test
  public void onJobEnd() throws Exception {
    LoggingAccumSparkListener accumSparkListener = new LoggingAccumSparkListener( logEntryAccumulator );
    accumSparkListener.onJobEnd( null );
    verify( logEntryAccumulator, times( 1 ) ).updateLogs();
  }

  @Test
  public void onStageSubmitted() throws Exception {
    LoggingAccumSparkListener accumSparkListener = new LoggingAccumSparkListener( logEntryAccumulator );
    accumSparkListener.onStageSubmitted( null );
    verify( logEntryAccumulator, times( 1 ) ).updateLogs();
  }

  @Test
  public void onStageCompleted() throws Exception {
    LoggingAccumSparkListener accumSparkListener = new LoggingAccumSparkListener( logEntryAccumulator );
    accumSparkListener.onStageCompleted( null );
    verify( logEntryAccumulator, times( 1 ) ).updateLogs();
  }

  @Test
  public void onApplicationEnd() throws Exception {
    LoggingAccumSparkListener accumSparkListener = new LoggingAccumSparkListener( logEntryAccumulator );
    accumSparkListener.onApplicationEnd( null );
    verify( logEntryAccumulator, times( 1 ) ).updateLogs();
  }

  @Test
  public void onApplicationStart() throws Exception {
    LoggingAccumSparkListener accumSparkListener = new LoggingAccumSparkListener( logEntryAccumulator );
    accumSparkListener.onApplicationStart( null );
    verify( logEntryAccumulator, times( 1 ) ).updateLogs();
  }

  @Test
  public void onTaskStart() throws Exception {
    LoggingAccumSparkListener accumSparkListener = new LoggingAccumSparkListener( logEntryAccumulator );
    accumSparkListener.onTaskStart( null );
    verify( logEntryAccumulator, times( 1 ) ).updateLogs();
  }

  @Test
  public void onTaskEnd() throws Exception {
    LoggingAccumSparkListener accumSparkListener = new LoggingAccumSparkListener( logEntryAccumulator );
    accumSparkListener.onTaskEnd( null );
    verify( logEntryAccumulator, times( 1 ) ).updateLogs();
  }

  @Test
  public void onOtherEvent() throws Exception {
    LoggingAccumSparkListener accumSparkListener = new LoggingAccumSparkListener( logEntryAccumulator );
    accumSparkListener.onOtherEvent( null );
    verify( logEntryAccumulator, times( 1 ) ).updateLogs();
  }
}
