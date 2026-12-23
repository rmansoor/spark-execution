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

import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.FinalOperationEvent;
import com.pentaho.di.engine.spark.impl.events.FinalizeAllOpsEvent;
import com.pentaho.di.engine.spark.impl.events.OperationEndedEvent;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.logger.OperationLogger;
import org.apache.spark.SparkContext;
import org.apache.spark.scheduler.LiveListenerBus;
import org.apache.spark.scheduler.SparkListenerJobEnd;
import org.apache.spark.scheduler.SparkListenerJobStart;
import org.apache.spark.scheduler.SparkListenerStageCompleted;
import org.apache.spark.scheduler.SparkListenerStageSubmitted;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.scheduler.StageInfo;
import org.apache.spark.storage.RDDInfo;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.engine.api.reporting.Status;
import scala.Option;
import scala.jdk.CollectionConverters;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.isA;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Created by fcamara on 17-04-2017.
 */
@RunWith( MockitoJUnitRunner.class ) public class OperationEventListenerTest extends BaseSparkTest {
  private static final String OPERATION_NAME = "Operation Test";
  private static final String PST_OPERATION_NAME = "Post Operation Test";
  private static final String SUCCEEDED_STATUS = "succeeded";
  private static final String FAILED_STATUS = "failed";
  private static final String ERROR_MSG = "Error description";
  //Spark Cancelled message
  private static final String SPARK_CANCELLED_MSG_PART =
    "Job 12 cancelled part of cancelled job group SampleOnCluster-f217585e-ab87-4ab3-984d-c6de3b867116";
  @Mock SparkContext sc;
  @Mock LiveListenerBus bus;
  OperationEventListener operationEventListener;
  @Mock private Subscriber subscriber;
  @Mock private OperationLogger operationLogger;
  @Mock private SparkOperation sparkOperation;
  private MetricsAccumulator metricsAccumulator;
  private LoggingToAccumAdapter loggingToAccumAdapter;

  @Before public void before() {
    metricsAccumulator = new MetricsAccumulator( this.javaSparkContext, OPERATION_NAME );
    loggingToAccumAdapter = new LoggingToAccumAdapter();
    when( subscriber.getLogger() ).thenReturn( operationLogger );
    when( sparkOperation.getId() ).thenReturn( OPERATION_NAME );
    when( sparkOperation.getUUID() ).thenReturn( OPERATION_NAME + UUID.randomUUID() );
    when( sc.listenerBus() ).thenReturn( bus );
    when( spiedJavaSparkContext.sc() ).thenReturn( sc );
  }

  @Test public void firstOperationSuccess() throws Exception {
    operationEventListener =
      new OperationEventListener( this.javaSparkContext, subscriber, sparkOperation, metricsAccumulator, loggingToAccumAdapter );
    operationEventListener.onJobStart( getJobStart( new String[] { sparkOperation.getUUID() }, 1 ) );
    operationEventListener.onStageSubmitted( getStageSubmitted( new String[] { sparkOperation.getUUID() } ) );
    operationEventListener.onStageCompleted( getStageCompleted( true, new String[] { sparkOperation.getUUID() } ) );
    operationEventListener.onOtherEvent( new FinalOperationEvent( sparkOperation.getUUID() ) );
    verify( subscriber, times( 2 ) ).updateMetrics( any() );
    verify( subscriber, times( 1 ) ).updateStatus( Status.FINISHED, null );
    verify( subscriber ).finalize( null );
  }

  @Test public void firstOperationSuccessDiffOrder() throws Exception {
    operationEventListener =
      new OperationEventListener( this.javaSparkContext, subscriber, sparkOperation, metricsAccumulator, loggingToAccumAdapter );
    operationEventListener.onJobStart( getJobStart( new String[] { sparkOperation.getUUID() }, 1 ) );
    operationEventListener.onStageSubmitted( getStageSubmitted( new String[] { sparkOperation.getUUID() } ) );
    operationEventListener.onOtherEvent( new FinalOperationEvent( sparkOperation.getUUID() ) );
    operationEventListener.onStageCompleted( getStageCompleted( true, new String[] { sparkOperation.getUUID() } ) );
    verify( subscriber, times( 1 ) ).updateMetrics( any() );
    verify( subscriber, times( 1 ) ).updateStatus( Status.FINISHED, null );
    verify( subscriber ).finalize( null );
  }

  @Test public void firstOperationFailed() throws Exception {
    operationEventListener =
      new OperationEventListener( this.javaSparkContext, subscriber, sparkOperation, metricsAccumulator, loggingToAccumAdapter );
    operationEventListener.onJobStart( getJobStart( new String[] { sparkOperation.getUUID() }, 1 ) );
    operationEventListener.onStageSubmitted( getStageSubmitted( new String[] { sparkOperation.getUUID() } ) );
    operationEventListener.onStageCompleted( getStageCompleted( false, new String[] { sparkOperation.getUUID() } ) );
    operationEventListener.onOtherEvent( new FinalOperationEvent( sparkOperation.getUUID() ) );
    verify( subscriber, times( 2 ) ).updateMetrics( any() );
    verify( subscriber, times( 1 ) ).updateStatus( Status.FAILED, ERROR_MSG );
    verify( subscriber ).finalize( isA( Throwable.class ) );
  }

  @Test public void firstOperationFailedDiffOrder() throws Exception {
    operationEventListener =
      new OperationEventListener( this.javaSparkContext, subscriber, sparkOperation, metricsAccumulator, loggingToAccumAdapter );
    operationEventListener.onJobStart( getJobStart( new String[] { sparkOperation.getUUID() }, 1 ) );
    operationEventListener.onStageSubmitted( getStageSubmitted( new String[] { sparkOperation.getUUID() } ) );
    operationEventListener.onOtherEvent( new FinalOperationEvent( sparkOperation.getUUID() ) );
    operationEventListener.onStageCompleted( getStageCompleted( false, new String[] { sparkOperation.getUUID() } ) );
    verify( subscriber, times( 1 ) ).updateMetrics( any() );
    verify( subscriber, times( 1 ) ).updateStatus( Status.FAILED, ERROR_MSG );
    verify( subscriber ).finalize( isA( Throwable.class ) );
  }

  @Test public void withPostOperationSuccess() throws Exception {
    Set<SparkOperation> sparkOperationList = new HashSet<>();
    SparkOperation postSparkOperation = getSparkOperation( PST_OPERATION_NAME );
    sparkOperationList.add( postSparkOperation );
    when( subscriber.getExpectedOutputs() ).thenReturn( sparkOperationList );
    operationEventListener =
      new OperationEventListener( this.javaSparkContext, subscriber, sparkOperation, metricsAccumulator, loggingToAccumAdapter );
    operationEventListener
      .onJobStart( getJobStart( new String[] { sparkOperation.getUUID(), postSparkOperation.getUUID() }, 1 ) );
    operationEventListener
      .onStageSubmitted( getStageSubmitted( new String[] { sparkOperation.getUUID(), postSparkOperation.getUUID() } ) );
    operationEventListener
      .onStageCompleted(
        getStageCompleted( true, new String[] { sparkOperation.getUUID(), postSparkOperation.getUUID() } ) );
    operationEventListener.onOtherEvent( new OperationEndedEvent( postSparkOperation.getUUID() ) );
    verify( subscriber, times( 1 ) ).updateMetrics( any() );
    verify( subscriber, times( 1 ) ).updateStatus( Status.FINISHED, null );
    verify( subscriber ).finalize( null );
  }

  @Test public void endOperationReceiveOperationEnded() throws Exception {
    operationEventListener =
      new OperationEventListener( this.javaSparkContext, subscriber, sparkOperation, metricsAccumulator, loggingToAccumAdapter );
    operationEventListener.onOtherEvent( new OperationEndedEvent( sparkOperation.getUUID() ) );
    //ignore
    verify( subscriber, times( 0 ) ).finalize( null );
  }

  @Test public void notEndOperationReceiveOperationEnded() throws Exception {
    Set<SparkOperation> sparkOperationList = new HashSet<>();
    SparkOperation postSparkOperation = getSparkOperation( PST_OPERATION_NAME );
    sparkOperationList.add( postSparkOperation );
    when( subscriber.getExpectedOutputs() ).thenReturn( sparkOperationList );
    operationEventListener =
      new OperationEventListener( this.javaSparkContext, subscriber, sparkOperation, metricsAccumulator, loggingToAccumAdapter );
    operationEventListener.onOtherEvent( new OperationEndedEvent( postSparkOperation.getUUID() ) );
    //ignore
    verify( subscriber, times( 1 ) ).finalize( null );
  }

  @Test public void operationWith2OutputRcv1OperationEnded() throws Exception {
    Set<SparkOperation> sparkOperationList = new HashSet<>();
    SparkOperation postSparkOperation = getSparkOperation( PST_OPERATION_NAME );
    SparkOperation otherSparkOperation = getSparkOperation( "OtherOperation" );
    sparkOperationList.add( postSparkOperation );
    sparkOperationList.add( otherSparkOperation );
    when( subscriber.getExpectedOutputs() ).thenReturn( sparkOperationList );
    operationEventListener =
      new OperationEventListener( this.javaSparkContext, subscriber, sparkOperation, metricsAccumulator, loggingToAccumAdapter );
    operationEventListener.onOtherEvent( new OperationEndedEvent( postSparkOperation.getUUID() ) );
    //ignore
    verify( subscriber, times( 0 ) ).finalize( null );
  }

  @Test public void operationWith2OutputRcv2OperationEnded() throws Exception {
    Set<SparkOperation> sparkOperationList = new HashSet<>();
    SparkOperation postSparkOperation = getSparkOperation( PST_OPERATION_NAME );
    SparkOperation otherSparkOperation = getSparkOperation( "OtherOperation" );
    sparkOperationList.add( postSparkOperation );
    sparkOperationList.add( otherSparkOperation );
    when( subscriber.getExpectedOutputs() ).thenReturn( sparkOperationList );
    operationEventListener =
      new OperationEventListener( this.javaSparkContext, subscriber, sparkOperation, metricsAccumulator, loggingToAccumAdapter );
    operationEventListener.onOtherEvent( new OperationEndedEvent( postSparkOperation.getUUID() ) );
    operationEventListener.onOtherEvent( new OperationEndedEvent( otherSparkOperation.getUUID() ) );
    //ignore
    verify( subscriber, times( 1 ) ).finalize( null );
  }

  @Test public void firstOperationThrowsException() throws Exception {

    operationEventListener =
      new OperationEventListener( spiedJavaSparkContext, subscriber, sparkOperation, metricsAccumulator, loggingToAccumAdapter );
    operationEventListener
      .onOtherEvent( new OperationErrorEvent( sparkOperation.getUUID(), new RuntimeException( "Exception" ) ) );
    verify( subscriber ).finalize( isA( Throwable.class ) );
    verify( spiedJavaSparkContext.sc().listenerBus(), times( 1 ) )
      .post( any( FinalizeAllOpsEvent.class ) );
  }

  @Test public void postOperationThrowsException() throws Exception {
    SparkOperation postSparkOperation = getSparkOperation( PST_OPERATION_NAME );
    operationEventListener =
      new OperationEventListener( spiedJavaSparkContext, subscriber, sparkOperation, metricsAccumulator, loggingToAccumAdapter );
    operationEventListener
      .onOtherEvent( new OperationErrorEvent( postSparkOperation.getUUID(), new RuntimeException( "Exception" ) ) );
    //ignore
    verify( subscriber, times( 0 ) ).finalize( isA( Throwable.class ) );
    verify( spiedJavaSparkContext.sc().listenerBus(), times( 0 ) )
      .post( any( FinalizeAllOpsEvent.class ) );
  }

  @Test public void noVerboseIfCancelledByUser() throws Exception {
    operationEventListener =
      new OperationEventListener( this.javaSparkContext, subscriber, sparkOperation, metricsAccumulator, loggingToAccumAdapter );
    operationEventListener.onJobStart( getJobStart( new String[] { sparkOperation.getUUID() }, 1 ) );
    operationEventListener.onStageSubmitted( getStageSubmitted( new String[] { sparkOperation.getUUID() } ) );
    SparkListenerTaskEnd taskEnd = mock( SparkListenerTaskEnd.class );
    when( taskEnd.stageId() ).thenReturn( 0 );
    operationEventListener.onTaskEnd( taskEnd );
    operationEventListener.onStageCompleted(
      getStageCompleted( false, new String[] { sparkOperation.getUUID() }, SPARK_CANCELLED_MSG_PART ) );
    operationEventListener
      .onOtherEvent( new OperationErrorEvent( sparkOperation.getUUID(), new RuntimeException( "Exception" ) ) );
    verify( operationLogger, times( 0 ) ).error( any(), any() );
    verify( subscriber ).finalize( isA( Throwable.class ) );
  }

  @Test public void onTaskEvent() throws Exception {
    operationEventListener =
      new OperationEventListener( this.javaSparkContext, subscriber, sparkOperation, metricsAccumulator, loggingToAccumAdapter );
    operationEventListener.onJobStart( getJobStart( new String[] { sparkOperation.getUUID() }, 1 ) );
    operationEventListener.onStageSubmitted( getStageSubmitted( new String[] { sparkOperation.getUUID() } ) );
    SparkListenerTaskEnd taskEnd = mock( SparkListenerTaskEnd.class );
    when( taskEnd.stageId() ).thenReturn( 0 );
    operationEventListener.onTaskEnd( taskEnd );
    operationEventListener.onStageCompleted( getStageCompleted( true, new String[] { sparkOperation.getUUID() } ) );
    operationEventListener.onOtherEvent( new FinalOperationEvent( sparkOperation.getUUID() ) );
    verify( subscriber, times( 3 ) ).updateMetrics( any() );
    verify( subscriber, times( 1 ) ).updateStatus( Status.FINISHED, null );
    verify( subscriber ).finalize( null );
  }

  @Test public void onTaskEventWrongStageId() throws Exception {
    operationEventListener =
      new OperationEventListener( this.javaSparkContext, subscriber, sparkOperation, metricsAccumulator, loggingToAccumAdapter );
    SparkListenerTaskEnd taskEnd = mock( SparkListenerTaskEnd.class );
    when( taskEnd.stageId() ).thenReturn( 0 );
    operationEventListener.onTaskEnd( taskEnd );
    verify( subscriber, times( 0 ) ).finalize( null );
  }

  @Test public void onApplicationEndEvent() throws Exception {
    operationEventListener =
      new OperationEventListener( this.javaSparkContext, subscriber, sparkOperation, metricsAccumulator, loggingToAccumAdapter );
    operationEventListener.onApplicationEnd( null );
    verify( subscriber ).finalize( null );
  }

  @Test public void testSkippedStages() throws Exception {
    SparkListenerJobEnd jobEnd = mock( SparkListenerJobEnd.class );
    when( jobEnd.jobId() ).thenReturn( 0 );

    operationEventListener =
      new OperationEventListener( this.javaSparkContext, subscriber, sparkOperation, metricsAccumulator, loggingToAccumAdapter );
    operationEventListener.onJobStart( getJobStart( new String[] { sparkOperation.getUUID() }, 2 ) );
    operationEventListener.onStageSubmitted( getStageSubmitted( new String[] { sparkOperation.getUUID() } ) );
    operationEventListener.onStageCompleted( getStageCompleted( true, new String[] { sparkOperation.getUUID() } ) );
    operationEventListener.onJobEnd( jobEnd );
    operationEventListener.onOtherEvent( new FinalOperationEvent( sparkOperation.getUUID() ) );
    verify( subscriber, times( 2 ) ).updateMetrics( any() );
    verify( subscriber, times( 1 ) ).updateStatus( Status.FINISHED, null );
    verify( subscriber ).finalize( null );
    verify( operationLogger ).debug( "Stage 1 was skipped. Marking as completed" );
  }

  @Test public void testSkippedStagesDiffOrder() throws Exception {
    SparkListenerJobEnd jobEnd = mock( SparkListenerJobEnd.class );
    when( jobEnd.jobId() ).thenReturn( 0 );

    operationEventListener =
      new OperationEventListener( this.javaSparkContext, subscriber, sparkOperation, metricsAccumulator, loggingToAccumAdapter );
    operationEventListener.onJobStart( getJobStart( new String[] { sparkOperation.getUUID() }, 2 ) );
    operationEventListener.onStageSubmitted( getStageSubmitted( new String[] { sparkOperation.getUUID() } ) );
    operationEventListener.onStageCompleted( getStageCompleted( true, new String[] { sparkOperation.getUUID() } ) );
    operationEventListener.onOtherEvent( new FinalOperationEvent( sparkOperation.getUUID() ) );
    operationEventListener.onJobEnd( jobEnd );
    verify( subscriber, times( 1 ) ).updateMetrics( any() );
    verify( subscriber, times( 1 ) ).updateStatus( Status.FINISHED, null );
    verify( subscriber ).finalize( null );
    verify( operationLogger ).debug( "Stage 1 was skipped. Marking as completed" );
  }

  @Test public void testNoStages() throws Exception {
    operationEventListener =
      new OperationEventListener( this.javaSparkContext, subscriber, sparkOperation, metricsAccumulator, loggingToAccumAdapter );
    operationEventListener.onOtherEvent( new FinalOperationEvent( sparkOperation.getUUID() ) );
    verify( subscriber, times( 1 ) ).updateMetrics( any() );
    verify( subscriber, times( 1 ) ).updateStatus( Status.FINISHED, null );
    verify( subscriber ).finalize( null );
  }

  private SparkListenerJobStart getJobStart( String[] operationNames, int nStages ) {
    SparkListenerJobStart jobStart = mock( SparkListenerJobStart.class );
    ArrayList<StageInfo> stageInfos = new ArrayList( nStages );
    for ( int i = 0; i < nStages; i++ ) {
      StageInfo stageInfo = mock( StageInfo.class );
      stageInfos.add( stageInfo );
      setStageInfo( stageInfo, operationNames, i, 0, true, null );
    }
    when( jobStart.stageInfos() ).thenReturn(
      CollectionConverters.CollectionHasAsScala( stageInfos ).asScala().toSeq() );
    return jobStart;
  }

  private SparkListenerStageSubmitted getStageSubmitted( String[] operationNames ) {
    SparkListenerStageSubmitted stageSubmitted = mock( SparkListenerStageSubmitted.class );
    StageInfo stageInfo = mock( StageInfo.class );
    when( stageSubmitted.stageInfo() ).thenReturn( stageInfo );
    setStageInfo( stageInfo, operationNames, 0, 0, true, null );
    return stageSubmitted;
  }

  private SparkListenerStageCompleted getStageCompleted( boolean success, String[] operationNames ) {
    return getStageCompleted( success, operationNames, ERROR_MSG );
  }

  private SparkListenerStageCompleted getStageCompleted( boolean success, String[] operationNames, String errorMsg ) {
    SparkListenerStageCompleted stageCompleted = mock( SparkListenerStageCompleted.class );
    StageInfo stageInfo = mock( StageInfo.class );
    when( stageCompleted.stageInfo() ).thenReturn( stageInfo );
    setStageInfo( stageInfo, operationNames, 0, 0, success, errorMsg );
    return stageCompleted;
  }

  private void setStageInfo( StageInfo stageInfo, String[] operationNames, int stageId, int attemptId,
                             boolean success, String errorMsg ) {
    when( stageInfo.stageId() ).thenReturn( stageId );
    when( stageInfo.attemptNumber() ).thenReturn( attemptId );

    List<RDDInfo> lRDDInfo = new ArrayList<>();
    for ( int i = 0; i < operationNames.length; i++ ) {
      RDDInfo rddInfo = mock( RDDInfo.class );
      lRDDInfo.add( rddInfo );
      when( rddInfo.name() ).thenReturn( operationNames[ i ] );
    }
    when( stageInfo.rddInfos() )
      .thenReturn( CollectionConverters.CollectionHasAsScala( lRDDInfo ).asScala().toSeq() );
    when( stageInfo.getStatusString() ).thenReturn( success ? SUCCEEDED_STATUS : FAILED_STATUS );
    when( stageInfo.failureReason() ).thenReturn( success ? Option.empty() : Option.apply( errorMsg ) );
  }

  private SparkOperation getSparkOperation( String sparkOperationName ) {
    return new SparkOperation() {
      private String operationUUID = null;

      @Override public String getId() {
        return sparkOperationName;
      }

      @Override public String getUUID() {
        return operationUUID == null ? ( operationUUID = sparkOperationName + "_" + UUID.randomUUID() ) : operationUUID;
      }

      @Override public void apply( Subscriber subscriber ) {

      }
    };
  }
}
