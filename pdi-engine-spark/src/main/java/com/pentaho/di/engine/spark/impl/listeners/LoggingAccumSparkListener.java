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
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerApplicationEnd;
import org.apache.spark.scheduler.SparkListenerApplicationStart;
import org.apache.spark.scheduler.SparkListenerEvent;
import org.apache.spark.scheduler.SparkListenerJobEnd;
import org.apache.spark.scheduler.SparkListenerJobStart;
import org.apache.spark.scheduler.SparkListenerStageCompleted;
import org.apache.spark.scheduler.SparkListenerStageSubmitted;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.scheduler.SparkListenerTaskStart;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Instances of this listener are tied to a particular Logging Acuumulator bound to either an Operation or the
 * Transformation itself.
 * <p>
 * When Spark completes a stage it will notify this listener. At that time we check the associated accumulator and
 * send the log entries over to the RxJava Logging Subject. From there it will be transformed into a LogEvent and sent
 * to subscribers.
 * <p>
 * Created by nbaker on 4/4/17.
 */
public class LoggingAccumSparkListener extends SparkListener {
  private final LogEntryAccumulator logEntryAccumulator;
  private Logger logger = LoggerFactory.getLogger( getClass() );

  public LoggingAccumSparkListener( LogEntryAccumulator logEntryAccumulator ) {
    this.logEntryAccumulator = logEntryAccumulator;
  }

  @Override public void onJobStart( SparkListenerJobStart jobStart ) {
    logEntryAccumulator.updateLogs();
  }

  @Override public void onJobEnd( SparkListenerJobEnd jobEnd ) {
    logEntryAccumulator.updateLogs();
  }

  @Override public void onStageSubmitted( SparkListenerStageSubmitted stageSubmitted ) {
    logEntryAccumulator.updateLogs();
  }

  @Override public void onStageCompleted( SparkListenerStageCompleted stageCompleted ) {
    logEntryAccumulator.updateLogs();
  }

  @Override public void onApplicationStart( SparkListenerApplicationStart applicationStart ) {
    logEntryAccumulator.updateLogs();
  }

  @Override public void onApplicationEnd( SparkListenerApplicationEnd applicationEnd ) {
    logEntryAccumulator.updateLogs();
  }

  @Override public void onTaskStart( SparkListenerTaskStart taskEnd ) {
    logEntryAccumulator.updateLogs();
  }

  @Override public void onTaskEnd( SparkListenerTaskEnd taskEnd ) {
    logEntryAccumulator.updateLogs();
  }

  @Override public void onOtherEvent( SparkListenerEvent event ) {
    logEntryAccumulator.updateLogs();
  }
}
