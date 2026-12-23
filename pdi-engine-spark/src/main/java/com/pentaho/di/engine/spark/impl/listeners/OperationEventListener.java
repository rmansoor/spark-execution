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
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.LogEntryAccumulator;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.FinalOperationEvent;
import com.pentaho.di.engine.spark.impl.events.FinalizeAllOpsEvent;
import com.pentaho.di.engine.spark.impl.events.OperationEndedEvent;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.logger.OperationLogger;
import io.reactivex.schedulers.Schedulers;
import io.reactivex.subjects.ReplaySubject;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerApplicationEnd;
import org.apache.spark.scheduler.SparkListenerEvent;
import org.apache.spark.scheduler.SparkListenerJobEnd;
import org.apache.spark.scheduler.SparkListenerJobStart;
import org.apache.spark.scheduler.SparkListenerStageCompleted;
import org.apache.spark.scheduler.SparkListenerStageSubmitted;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.scheduler.StageInfo;
import org.pentaho.di.engine.api.reporting.LogEntry;
import org.pentaho.di.engine.api.reporting.Metrics;
import org.pentaho.di.engine.api.reporting.Status;
import org.pentaho.di.i18n.BaseMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.jdk.CollectionConverters;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.base.Strings.isNullOrEmpty;

/**
 * There is one OperationEventListener for each Kettle Step.
 * This class is responsible for gathering all the metrics and status of the jobs and/or stages associated
 * with the kettle step and send it back to client.
 * Also responsible for defining when a kettle step is finished executing.
 * There is some special logic for special cases:
 * 1) Spark in some cases define stages in the DAG that are skipped at execution time
 * 2) In some cases Spark doesn't created stages and only the application end occurs
 * 3) Spark 2.1 API doesn't permit to remove SparkListener from SparkContext
 *
 * @author fcamara
 * <p>
 * Created by fcamara on 06-04-2017.
 */
public class OperationEventListener extends SparkListener {
  private static final Class<?> PKG = OperationEventListener.class;
  //messages
  private static final String STAGE_SKIPPED = "OperationEventListener.StageSkipped";
  private static final String START_EXECUTION_STAGE_ATTEMPTS_TASKS =
    "OperationEventListener.StartExecutionOnStageAttempsTotalTasks";
  private static final String OPERATION_STAGE_COMPLETED = "OperationEventListener.OperationStageCompleted";
  private static final String FINISHED_PROCESSING = "OperationEventListener.FinishedProcessing";
  private static final String OPERATION_ALL_STAGES_COMPLETED = "OperationEventListener.OperationAllStagesCompleted";
  private static final String OPERATION_ERROR = "OperationEventListener.OperationError";
  private static final String OPERATION_CANCELLED = "OperationEventListener.OperationCancelled";
  //Spark Cancelled message
  private static final String SPARK_CANCELLED_MSG_PART = "cancelled part of cancelled job group";
  private static final String SUCCEEDED_STATUS = "succeeded";
  private final JavaSparkContext javaSparkContext;
  private final Subscriber subscriber;
  private final String operationName;
  private final String operationUUID;
  private final boolean endOperation;
  private final boolean onlyOneOperation;
  private Logger logger = LoggerFactory.getLogger( getClass() );
  private List<String> outputOps = new ArrayList<>();
  //status
  private String msgError = null;
  private Status stageStatus = Status.FINISHED;
  private Throwable throwable = null;

  private AtomicInteger nextStepsEnded = new AtomicInteger( 0 );
  private AtomicBoolean readyToFinalize = new AtomicBoolean( false );
  private AtomicBoolean finalized = new AtomicBoolean( false );
  private AtomicBoolean cancelledByUser = new AtomicBoolean( false );
  private AtomicBoolean operationErrorPrinted = new AtomicBoolean( false );

  // Spark 2.1 API doesn't permit to remove SparkListener from SparkContext, only Spark 2.2
  // So for now after setting listenerClose to true we will ignore all the events
  // avoiding unnecessary processing. However this does not prevent some memory leaks,
  // since we add new listeners for every transformation execution.
  // Related link: SPARK-18975
  private AtomicBoolean listenerClosed = new AtomicBoolean( false );

  private ConcurrentHashMap<Integer, Boolean> operationStageStatus = new ConcurrentHashMap<>();
  private ConcurrentHashMap<Integer, ArrayList<Integer>> jobStageRelation = new ConcurrentHashMap<>();

  private MetricsAccumulator metricsAccumulator;
  private LoggingToAccumAdapter loggingToAccumAdapter;
  private ReplaySubject<LogEntry> loggingSubject;

  public OperationEventListener( JavaSparkContext javaSparkContext, Subscriber subscriber, SparkOperation operation,
                                 MetricsAccumulator metricsAccumulator, LoggingToAccumAdapter loggingToAccumAdapter ) {
    this.javaSparkContext = javaSparkContext;
    this.subscriber = subscriber;
    this.operationName = operation.getId();
    this.operationUUID = operation.getUUID();
    this.metricsAccumulator = metricsAccumulator;
    this.loggingToAccumAdapter = loggingToAccumAdapter;
    subscriber.getExpectedOutputs().stream().forEach( op -> outputOps.add( op.getUUID() ) );
    subscriber.getExpectedErrorOutputs().stream().forEach( op -> outputOps.add( op.getUUID() ) );
    endOperation = outputOps == null || outputOps.isEmpty();
    // if no inputs and no outputs then there is only one operation
    onlyOneOperation =
      ( subscriber.getDatasetInputs() == null || subscriber.getDatasetInputs().isEmpty() ) && endOperation;
    this.loggingSubject = ReplaySubject
      .createWithTimeAndSize( SparkEngineContext.REPLAY_BUFFER_MAX_AGE, TimeUnit.SECONDS, Schedulers.trampoline(),
        SparkEngineContext.REPLAY_BUFFER_MAX_SIZE );
  }

  @Override public void onJobStart( SparkListenerJobStart jobStart ) {
    // Listener is closed means that this listener relates with a finished execution.
    // see comments above
    if ( listenerClosed.get() ) {
      return;
    }
    if ( jobStart != null && jobStart.stageInfos() != null ) {
      CollectionConverters.SeqHasAsJava( jobStart.stageInfos() ).asJava().stream().forEach( stageInfo -> {
        boolean hasRDDwithOperationUUID = CollectionConverters.SeqHasAsJava( stageInfo.rddInfos() ).asJava().stream()
          .filter( rddinfo -> ( onlyOneOperation || operationUUID.equals( rddinfo.name() ) || outputOps
            .contains( rddinfo.name() ) ) )
          .count() > 0;
        if ( hasRDDwithOperationUUID ) {
          operationStageStatus.put( stageInfo.stageId(), Boolean.FALSE );
        }
        ArrayList<Integer> stages = jobStageRelation.get( jobStart.jobId() );
        if ( stages == null ) {
          stages = new ArrayList<>();
        }
        if ( !stages.contains( stageInfo.stageId() ) ) {
          // let's keep the relation between job and stages.
          // One job can have one or more stages, one stage can only belong to one job
          // This way we can keep track of stages that were skipped (not executed)
          jobStageRelation.put( jobStart.jobId(), stages );
          // keep all the stages related with this operation
          stages.add( stageInfo.stageId() );
        }
      } );
    }
  }

  @Override public void onJobEnd( SparkListenerJobEnd jobEnd ) {
    // Listener is closed means that this listener relates with a finished execution.
    // see comments above
    if ( listenerClosed.get() ) {
      return;
    }
    if ( jobEnd != null && jobStageRelation.get( jobEnd.jobId() ) != null ) {
      jobStageRelation.get( jobEnd.jobId() ).forEach( stageId -> {
        if ( operationStageStatus.get( stageId ) != null && !operationStageStatus.get( stageId ) ) {
          // if the job ended this means that all the stages related should be finished
          // if not then is because it was skipped
          operationStageStatus.put( stageId, Boolean.TRUE );
          subscriber.getLogger().debug( BaseMessages.getString( PKG, STAGE_SKIPPED, stageId ) );
        }
      } );
      ifReadyFinalize();
    }
  }

  @Override public void onStageSubmitted( SparkListenerStageSubmitted stageSubmitted ) {
    // Listener is closed means that this listener relates with a finished execution.
    // see comments above
    if ( listenerClosed.get() ) {
      return;
    }
    if ( stageSubmitted != null && stageSubmitted.stageInfo() != null
      && stageSubmitted.stageInfo().rddInfos() != null ) {
      boolean isThisOperationStage = operationStageStatus.containsKey( stageSubmitted.stageInfo().stageId() );
      if ( isThisOperationStage ) {
        if ( stageStatus != Status.RUNNING && stageStatus != Status.FAILED ) {
          StageInfo stageInfo = stageSubmitted.stageInfo();
          stageStatus = Status.RUNNING;
          updateStatus();
          subscriber.getLogger().debug( BaseMessages
            .getString( PKG, START_EXECUTION_STAGE_ATTEMPTS_TASKS, stageInfo.stageId(), stageInfo.attemptNumber(),
              stageInfo.numTasks() ) );
          logger.debug( BaseMessages
            .getString( PKG, START_EXECUTION_STAGE_ATTEMPTS_TASKS, stageInfo.stageId(), stageInfo.attemptNumber(),
              stageInfo.numTasks() ) );
        }
      }
    }
  }

  @Override public void onStageCompleted( SparkListenerStageCompleted stageCompleted ) {
    // Listener is closed means that this listener relates with a finished execution.
    // see comments above
    if ( listenerClosed.get() ) {
      return;
    }
    if ( stageCompleted != null && stageCompleted.stageInfo() != null ) {
      if ( operationStageStatus.containsKey( stageCompleted.stageInfo().stageId() ) ) {
        StageInfo stageInfo = stageCompleted.stageInfo();
        //mark the stage as finalized
        logger.debug( BaseMessages.getString( PKG, OPERATION_STAGE_COMPLETED, operationName, stageInfo.name() ) );
        operationStageStatus.put( stageInfo.stageId(), Boolean.TRUE );
        //read the status if actual state is different of failed
        if ( stageStatus != Status.FAILED ) {
          stageStatus = SUCCEEDED_STATUS.equals( stageInfo.getStatusString() ) ? Status.FINISHED : Status.FAILED;
          msgError = stageInfo.failureReason().isEmpty() ? null : stageInfo.failureReason().get();
          // if stage status is equal to failed and the message error refers to jog group cancelled
          // is because the transformation was cancelled by the user or abort step.
          // So let's mark cancelled by user and be less error verbose
          if ( stageStatus == Status.FAILED && msgError != null && msgError.contains( SPARK_CANCELLED_MSG_PART ) ) {
            cancelledByUser.set( true );
            operationErrorPrinted.getAndSet( true );
            subscriber.getLogger().debug( BaseMessages.getString( PKG, OPERATION_CANCELLED, operationName, msgError ) );
          }
        }
        ifReadyFinalize();
      }
    }
  }

  @Override public void onTaskEnd( SparkListenerTaskEnd taskEnd ) {
    // Listener is closed means that this listener relates with a finished execution.
    // see comments above
    if ( listenerClosed.get() ) {
      return;
    }
    if ( taskEnd != null ) {
      if ( operationStageStatus.containsKey( taskEnd.stageId() ) ) {
        updateMetrics();
      }
    }
  }

  @Override public void onOtherEvent( SparkListenerEvent event ) {
    // Listener is closed means that this listener relates with a finished execution.
    // see comments above
    if ( listenerClosed.get() ) {
      return;
    }
    if ( event instanceof FinalOperationEvent ) {
      finalOperationEvent( (FinalOperationEvent) event );
    } else if ( event instanceof OperationErrorEvent ) {
      operationErrorEvent( (OperationErrorEvent) event );
    } else if ( event instanceof OperationEndedEvent ) {
      operationEndedEvent( (OperationEndedEvent) event );
    } else if ( event instanceof FinalizeAllOpsEvent && !finalized.get() ) {
      finalizeOperation();
    }
  }

  @Override public void onApplicationEnd( SparkListenerApplicationEnd applicationEnd ) {
    // Listener is closed means that this listener relates with a finished execution.
    // see comments above
    if ( listenerClosed.get() ) {
      return;
    }
    finalizeOperation();
  }

  private void finalOperationEvent( FinalOperationEvent event ) {
    if ( operationUUID.equals( event.getOperation() ) ) {
      readyToFinalize.set( true );
      // if the stagecompleted event didn't happen let's wait because of the metrics
      // and finalize then
      if ( allStagesCompleted() ) {
        updateMetrics();
        //if no stages this means no process happen
        //so the onStageCompleted and onTaskEnd event will not happen
        if ( operationStageStatus.size() == 0 ) {
          stageStatus = Status.FINISHED;
          updateStatus();
        }
        finalizeOperation();
      }
      OperationEndedEvent.sendEvent( javaSparkContext, operationUUID );
    }
  }

  private void operationEndedEvent( OperationEndedEvent event ) {
    if ( !endOperation && outputOps.contains( event.getOperation() ) ) {
      if ( !finalized.get() && nextStepEndedInc() >= outputOps.size() ) {
        readyToFinalize.set( true );
        logSummary();

        // if the stagecompleted event didn't happen let's wait because of the metrics
        // and finalize then
        if ( allStagesCompleted() ) {
          //if no stages this means no process happen
          //so the onStageCompleted and onTaskEnd event will not happen
          if ( operationStageStatus.size() == 0 ) {
            stageStatus = Status.FINISHED;
            updateMetrics();
            updateStatus();
          }
          finalizeOperation();
        }
        OperationEndedEvent.sendEvent( javaSparkContext, operationUUID );
      }
    }
  }

  private void operationErrorEvent( OperationErrorEvent event ) {
    if ( operationUUID.equals( event.getOperation() ) ) {
      this.throwable = event.getThrowable();
      this.msgError = event.getMessage();
      if ( !operationErrorPrinted.getAndSet( true ) ) {
        if ( !cancelledByUser.get() ) {
          if ( throwable != null ) {
            subscriber.getLogger().error( msgError, throwable );
          } else if ( msgError != null ) {
            subscriber.getLogger().error( msgError );
          } else {
            subscriber.getLogger().error( BaseMessages.getString( PKG, OPERATION_ERROR, operationName ) );
          }
        } else {
          subscriber.getLogger().debug( BaseMessages
            .getString( PKG, OPERATION_CANCELLED, operationName,
              this.throwable != null ? throwable.getMessage() : "" ) );
        }
      }

      finalizeOperation();
      // now let's send event so other operations can finalize
      FinalizeAllOpsEvent.sendEvent( javaSparkContext );
    }
  }

  private void updateMetrics() {
    //update metrics
    subscriber.updateMetrics( metrics -> new Metrics( metricsAccumulator.getRowIn(), metricsAccumulator.getRowOut(),
      metricsAccumulator.getRowError(), metricsAccumulator.getRowInFlight() ) );
  }

  private void logSummary() {
    long lr = metricsAccumulator.getRowIn();
    long lw = metricsAccumulator.getRowOut();
    long le = metricsAccumulator.getRowError();

    OperationLogger opLogger = subscriber.getLogger();

    opLogger.detailed( BaseMessages
      .getString( PKG, FINISHED_PROCESSING, String.valueOf( lr ), String.valueOf( lw ), String.valueOf( le ) ) );
  }

  private void updateStatus() {
    //update status
    subscriber.updateStatus( stageStatus, msgError );
  }

  private void updateLogs() {
    LogEntryAccumulator
      .updateLogs( operationName, loggingToAccumAdapter.getAccumulator( operationName ), loggingSubject );
  }

  private void finalizeOperation() {
    finalized.set( true );
    // before ending let's send back the Log Entry from the operation accumulator
    updateLogs();
    if ( throwable != null ) {
      subscriber.finalize( throwable );
    } else {
      subscriber.finalize( isNullOrEmpty( msgError ) ? null : new Throwable( msgError ) );
    }
    // Finalizing the Operation this means that we don't need to keep sending metrics and status back
    // In the future we should remove this listener from the spark context, see comments above
    // For now let's close this listener no events will be treated after this
    listenerClosed.set( true );
  }

  private void ifReadyFinalize() {
    // if all the stages where this operation is involved are finished
    if ( allStagesCompleted() ) {
      logger.debug( BaseMessages.getString( PKG, OPERATION_ALL_STAGES_COMPLETED, operationName ) );
      if ( !isNullOrEmpty( msgError ) && !operationErrorPrinted.getAndSet( true ) ) {
        subscriber.getLogger().error( msgError );
      }
      // before ending let's send back the Log Entry from the operation accumulator
      updateLogs();
      updateMetrics();
      updateStatus();
      // if is ready to finalized and not finalized yet
      // is because it was waiting for metric & status updated
      // so now we can finalize
      if ( readyToFinalize.get() && !finalized.get() ) {
        finalizeOperation();
      }
    }
  }

  private int nextStepEndedInc() {
    return nextStepsEnded.incrementAndGet();
  }

  private boolean allStagesCompleted() {
    return operationStageStatus.values().stream().allMatch( Boolean::booleanValue );
  }

  @VisibleForTesting public Throwable getThrowable() {
    return throwable;
  }
}
