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

import com.pentaho.di.engine.spark.impl.accumulators.CustomCollectionAccumulator;
import com.pentaho.di.engine.spark.impl.events.FinalOperationEvent;
import com.pentaho.di.engine.spark.util.LogTableBuilder;
import org.apache.spark.executor.TaskMetrics;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerEvent;
import org.apache.spark.scheduler.SparkListenerJobStart;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.scheduler.TaskInfo;
import org.pentaho.di.engine.api.reporting.LogEntry;
import org.pentaho.di.engine.api.reporting.LogLevel;
import org.pentaho.di.i18n.BaseMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.jdk.CollectionConverters;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;


/**
 * Created by fcamara on 6/11/2017.
 */
public class SparkTaskMetricsListener extends SparkListener {
  private static final Class<?> PKG = SparkTaskMetricsListener.class;
  //TODO validate the date format
  private static final DateTimeFormatter dtf = DateTimeFormatter.ofPattern( "yyyy-MM-dd HH:mm:ss" );
  //messages
  private static final String NO_TASK_ROWS = "SparkTaskMetricsListener.NoTaskMetrics";
  private static final String[] HEARDER_COLS =
    BaseMessages.getString( PKG, "SparkTaskMetricsListener.Columns" ).split( "," );
  private static final String MS = " ms";
  private static final String BYTES = " bytes";
  private static final String BYTES_METRICS = " bytes / ";
  private static final String EMPTY_STR = "";
  private static final String COMMA = ", ";
  private final CustomCollectionAccumulator<LogEntry> transformationLog;
  private Logger logger = LoggerFactory.getLogger( getClass() );
  private Map<Integer, String> stageJobRel = new HashMap<>();
  private Map<Long, Row> taskRows = new HashMap<>();

  public SparkTaskMetricsListener( CustomCollectionAccumulator<LogEntry> transformationLog ) {
    this.transformationLog = transformationLog;
  }

  private static void buildHeader( LogTableBuilder tableBuilder ) {
    tableBuilder.addRow(
      HEARDER_COLS[ 0 ], HEARDER_COLS[ 1 ], HEARDER_COLS[ 2 ], HEARDER_COLS[ 3 ], HEARDER_COLS[ 4 ], HEARDER_COLS[ 5 ],
      HEARDER_COLS[ 6 ], HEARDER_COLS[ 7 ], HEARDER_COLS[ 8 ], HEARDER_COLS[ 9 ], HEARDER_COLS[ 10 ],
      HEARDER_COLS[ 11 ],
      HEARDER_COLS[ 12 ], HEARDER_COLS[ 13 ], HEARDER_COLS[ 14 ], HEARDER_COLS[ 15 ], HEARDER_COLS[ 16 ],
      HEARDER_COLS[ 17 ]
    );
  }

  private static void buildRow( LogTableBuilder tableBuilder, Row row ) {
    tableBuilder.addRow(
      row.getTaskId(), row.getStageId(), row.getJobIds(), row.getStageAttempts(), row.getTaskAttempts(),
      row.getStatus(),
      row.getLocality(), row.getExecutorIdHost(),
      row.getLaunchTime(), row.getDuration(), row.getSchedularDelay(), row.getDeserializationTime(), row.getGcTime(),
      row.getResultSerializationTime(), row.getGettingResultTime(), row.getPeakExecutionMemory(),
      row.getShuffleReadSizeRecords(), row.getErrors()
    );
  }

  @Override public void onJobStart( SparkListenerJobStart jobStart ) {
    if ( jobStart != null && jobStart.stageInfos() != null ) {
      CollectionConverters.SeqHasAsJava( jobStart.stageInfos() ).asJava().stream().forEach( stageInfo -> {
        String jobs = stageJobRel.get( stageInfo.stageId() );
        jobs = ( jobs == null ? EMPTY_STR : COMMA ) + jobStart.jobId();
        stageJobRel.put( stageInfo.stageId(), jobs );
      } );
    }
  }

  @Override public void onTaskEnd( SparkListenerTaskEnd taskEnd ) {
    if ( taskEnd != null && taskEnd.taskInfo() != null && taskEnd.taskMetrics() != null ) {
      TaskInfo taskInfo = taskEnd.taskInfo();
      TaskMetrics taskMetrics = taskEnd.taskMetrics();
      Row row = taskRows.get( taskInfo.taskId() );
      if ( row == null ) {
        row = new Row();
        taskRows.put( taskInfo.taskId(), row );
      }
      row.setTaskId( taskInfo.taskId() );
      row.setStageId( taskEnd.stageId() );
      row.setJobIds( stageJobRel.get( taskEnd.stageId() ) );
      row.setStageAttempts( taskEnd.stageAttemptId() );
      row.setTaskAttempts( taskInfo.attemptNumber() );
      row.setStatus( taskInfo.status() );
      row.setLocality( taskInfo.taskLocality() == null ? EMPTY_STR : taskInfo.taskLocality().toString() );
      row.setExecutorIdHost( taskInfo.executorId() );
      Instant instant = new Date( taskInfo.launchTime() ).toInstant();
      LocalDateTime launchTime = LocalDateTime.ofInstant( instant, ZoneId.systemDefault() );
      row.setLaunchTime( launchTime.format( dtf ) );
      //TODO: convert to seconds, minutes, hours, days
      row.setDuration( taskInfo.duration() + MS );
      row.setSchedularDelay( calculateSchedularDelay( taskInfo, taskMetrics ) + MS );
      row.setDeserializationTime( taskMetrics.executorDeserializeTime() + MS );
      row.setGcTime( taskMetrics.jvmGCTime() + MS );
      row.setResultSerializationTime( taskMetrics.resultSerializationTime() + MS );
      row.setGettingResultTime( calculateGettingResultTime( taskInfo ) + MS );
      row.setPeakExecutionMemory( taskMetrics.peakExecutionMemory() + BYTES );
      row.setShuffleReadSizeRecords(
        taskMetrics.shuffleReadMetrics() == null ? EMPTY_STR : (
          taskMetrics.shuffleReadMetrics().totalBytesRead() + BYTES_METRICS + taskMetrics.shuffleReadMetrics()
            .recordsRead() ) );
      row.setErrors( ( taskInfo.failed() && taskEnd.reason() != null ) ? taskEnd.reason().toString() : EMPTY_STR );
    }
  }

  @Override public void onOtherEvent( SparkListenerEvent event ) {
    if ( event instanceof FinalOperationEvent ) {
      sendMetrics();
    }
  }

  private void sendMetrics() {
    String metricsTable = createTable();
    LogEntry.LogEntryBuilder logEntryBuilder = new LogEntry.LogEntryBuilder().withMessage( metricsTable )
      .withLogLevel( LogLevel.DEBUG )
      .withTimestamp( new Date() );
    transformationLog.add( logEntryBuilder.build() );
  }

  private long calculateGettingResultTime( TaskInfo taskInfo ) {
    return taskInfo.gettingResultTime() == 0 ? 0 : ( taskInfo.finishTime() - taskInfo.gettingResultTime() );
  }

  private long calculateSchedularDelay( TaskInfo taskInfo, TaskMetrics taskMetrics ) {
    long totalExecutionTime = taskInfo.finishTime() - taskInfo.launchTime();
    long executorOverhead = ( taskMetrics.executorDeserializeTime() + taskMetrics.resultSerializationTime() );
    return Math.max( 0,
      totalExecutionTime - taskMetrics.executorRunTime() - executorOverhead - calculateGettingResultTime( taskInfo ) );
  }

  private String createTable() {
    if ( !taskRows.isEmpty() ) {
      LogTableBuilder tableBuilder = new LogTableBuilder();
      //Header
      buildHeader( tableBuilder );
      taskRows.forEach( ( k, v ) -> buildRow( tableBuilder, v ) );
      return tableBuilder.toString();
    } else {
      return BaseMessages.getString( PKG, NO_TASK_ROWS );
    }
  }

  private class Row {
    private String taskId = null;
    private String stageId = null;
    private String jobIds = null;
    private String stageAttempts = null;
    private String taskAttempts = null;
    private String status = null;
    private String locality = null;
    private String executorIdHost = null;
    private String launchTime = null;
    private String duration = null;
    private String schedularDelay = null;
    private String deserializationTime = null;
    private String gcTime = null;
    private String resultSerializationTime = null;
    private String gettingResultTime = null;
    private String peakExecutionMemory = null;
    private String shuffleReadSizeRecords = null;
    private String errors = null;

    public Row() {
    }

    String getTaskId() {
      return taskId;
    }

    void setTaskId( long taskId ) {
      this.taskId = String.valueOf( taskId );
    }

    String getStageId() {
      return stageId;
    }

    void setStageId( int stageId ) {
      this.stageId = String.valueOf( stageId );
    }

    String getJobIds() {
      return jobIds;
    }

    void setJobIds( String jobIds ) {
      this.jobIds = jobIds;
    }

    String getStageAttempts() {
      return stageAttempts;
    }

    void setStageAttempts( int stageAttempts ) {
      this.stageAttempts = String.valueOf( stageAttempts );
    }

    String getTaskAttempts() {
      return taskAttempts;
    }

    void setTaskAttempts( int taskAttempts ) {
      this.taskAttempts = String.valueOf( taskAttempts );
    }

    String getStatus() {
      return status;
    }

    void setStatus( String status ) {
      this.status = status;
    }

    String getLocality() {
      return locality;
    }

    void setLocality( String locality ) {
      this.locality = locality;
    }

    String getExecutorIdHost() {
      return executorIdHost;
    }

    void setExecutorIdHost( String executorIdHost ) {
      this.executorIdHost = executorIdHost;
    }

    String getLaunchTime() {
      return launchTime;
    }

    void setLaunchTime( String launchTime ) {
      this.launchTime = launchTime;
    }

    String getDuration() {
      return duration;
    }

    void setDuration( String duration ) {
      this.duration = duration;
    }

    String getSchedularDelay() {
      return schedularDelay;
    }

    void setSchedularDelay( String schedularDelay ) {
      this.schedularDelay = schedularDelay;
    }

    String getDeserializationTime() {
      return deserializationTime;
    }

    void setDeserializationTime( String deserializationTime ) {
      this.deserializationTime = deserializationTime;
    }

    String getGcTime() {
      return gcTime;
    }

    void setGcTime( String gcTime ) {
      this.gcTime = gcTime;
    }

    String getResultSerializationTime() {
      return resultSerializationTime;
    }

    void setResultSerializationTime( String resultSerializtionTime ) {
      this.resultSerializationTime = resultSerializtionTime;
    }

    String getGettingResultTime() {
      return gettingResultTime;
    }

    void setGettingResultTime( String gettingResultTime ) {
      this.gettingResultTime = gettingResultTime;
    }

    String getPeakExecutionMemory() {
      return peakExecutionMemory;
    }

    void setPeakExecutionMemory( String peakExecutionMemory ) {
      this.peakExecutionMemory = peakExecutionMemory;
    }

    String getShuffleReadSizeRecords() {
      return shuffleReadSizeRecords;
    }

    void setShuffleReadSizeRecords( String shuffleReadSizeRecords ) {
      this.shuffleReadSizeRecords = shuffleReadSizeRecords;
    }

    String getErrors() {
      return errors;
    }

    void setErrors( String errors ) {
      this.errors = errors;
    }
  }
}
