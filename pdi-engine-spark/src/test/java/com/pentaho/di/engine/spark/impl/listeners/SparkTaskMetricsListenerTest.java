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
import org.apache.spark.TaskEndReason;
import org.apache.spark.executor.ShuffleReadMetrics;
import org.apache.spark.executor.TaskMetrics;
import org.apache.spark.scheduler.SparkListenerJobStart;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.scheduler.StageInfo;
import org.apache.spark.scheduler.TaskInfo;
import org.apache.spark.storage.RDDInfo;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import scala.Enumeration;
import scala.jdk.CollectionConverters;

import java.util.ArrayList;
import java.util.List;

import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Created by fcamara on 6/14/2017.
 */
@RunWith( MockitoJUnitRunner.class ) public class SparkTaskMetricsListenerTest {

  @Mock private CustomCollectionAccumulator transfAccum;
  private SparkTaskMetricsListener sparkTaskMetricsListener;

  @Before
  public void before() {
    sparkTaskMetricsListener = new SparkTaskMetricsListener( transfAccum );
  }

  @Test
  public void testTaskSuccess() throws Exception {
    sparkTaskMetricsListener.onJobStart( getJobStart( new String[] { "OperationID" }, true ) );
    sparkTaskMetricsListener.onTaskEnd( getTaskInfo( true ) );
    sparkTaskMetricsListener.onOtherEvent( new FinalOperationEvent( "OperationID" ) );
    verify( transfAccum ).add( any() );
  }

  @Test
  public void testTaskFailed() throws Exception {
    sparkTaskMetricsListener.onJobStart( getJobStart( new String[] { "OperationID" }, false ) );
    sparkTaskMetricsListener.onTaskEnd( getTaskInfo( false ) );
    sparkTaskMetricsListener.onOtherEvent( new FinalOperationEvent( "OperationID" ) );
    verify( transfAccum ).add( any() );
  }

  @Test
  public void testNullValues() throws Exception {
    sparkTaskMetricsListener.onJobStart( null );
    sparkTaskMetricsListener.onTaskEnd( null );
    sparkTaskMetricsListener.onOtherEvent( new FinalOperationEvent( "OperationID" ) );
    // just to validate no uncaught Exceptions
  }

  @Test
  public void testNoTaks() throws Exception {
    sparkTaskMetricsListener.onJobStart( getJobStart( new String[] { "OperationID" }, true ) );
    sparkTaskMetricsListener.onOtherEvent( new FinalOperationEvent( "OperationID" ) );

    verify( transfAccum ).add( any() );
  }

  @Test
  public void testFinalOperationEnded() throws Exception {
    sparkTaskMetricsListener.onJobStart( getJobStart( new String[] { "OperationID" }, true ) );
    sparkTaskMetricsListener.onOtherEvent( new FinalOperationEvent( "OperationID" ) );

    verify( transfAccum ).add( any() );
  }

  private SparkListenerJobStart getJobStart( String[] operationNames, boolean success ) {
    SparkListenerJobStart jobStart = mock( SparkListenerJobStart.class );
    ArrayList<StageInfo> stageInfos = new ArrayList( 1 );
    StageInfo stageInfo = mock( StageInfo.class );
    stageInfos.add( stageInfo );
    setStageInfo( stageInfo, operationNames, 0, 0, success );
    when( jobStart.stageInfos() ).thenReturn(
      CollectionConverters.CollectionHasAsScala( stageInfos ).asScala().toSeq() );
    return jobStart;
  }

  private void setStageInfo( StageInfo stageInfo, String[] operationNames, int stageId, int attemptId,
                             boolean success ) {
    when( stageInfo.stageId() ).thenReturn( stageId );

    List<RDDInfo> lRDDInfo = new ArrayList<>();
    for ( int i = 0; i < operationNames.length; i++ ) {
      RDDInfo rddInfo = mock( RDDInfo.class );
      lRDDInfo.add( rddInfo );
    }
  }

  private SparkListenerTaskEnd getTaskInfo( boolean success ) {
    SparkListenerTaskEnd taskEnd = mock( SparkListenerTaskEnd.class );
    TaskInfo taskInfo = mock( TaskInfo.class );
    TaskMetrics taskMetrics = mock( TaskMetrics.class );

    //setting taskEnd
    doReturn( 0 ).when( taskEnd ).stageId();
    doReturn( 0 ).when( taskEnd ).stageAttemptId();

    doReturn( taskInfo ).when( taskEnd ).taskInfo();
    doReturn( taskMetrics ).when( taskEnd ).taskMetrics();

    //setting taskInfo
    doReturn( 0l ).when( taskInfo ).taskId();
    doReturn( 0 ).when( taskInfo ).attemptNumber();
    Enumeration.Value value = mock( Enumeration.Value.class );
    doReturn( value ).when( taskInfo ).taskLocality();
    doReturn( "NODE_LOCAL" ).when( value ).toString();
    doReturn( "LOCAL / 192.122.33.1" ).when( taskInfo ).executorId();
    doReturn( System.currentTimeMillis() ).when( taskInfo ).launchTime();
    doReturn( System.currentTimeMillis() ).when( taskInfo ).finishTime();
    doReturn( System.currentTimeMillis() ).when( taskInfo ).gettingResultTime();
    doReturn( System.currentTimeMillis() ).when( taskInfo ).duration();

    //setting taskMetrics
    doReturn( System.currentTimeMillis() ).when( taskMetrics ).executorDeserializeTime();
    doReturn( System.currentTimeMillis() ).when( taskMetrics ).executorRunTime();
    doReturn( System.currentTimeMillis() ).when( taskMetrics ).jvmGCTime();
    doReturn( System.currentTimeMillis() ).when( taskMetrics ).resultSerializationTime();
    doReturn( System.currentTimeMillis() ).when( taskMetrics ).peakExecutionMemory();

    //ShuffleReadSizeRecords
    ShuffleReadMetrics shuffleReadMetrics = mock( ShuffleReadMetrics.class );
    doReturn( shuffleReadMetrics ).when( taskMetrics ).shuffleReadMetrics();
    doReturn( 1000l ).when( shuffleReadMetrics ).totalBytesRead();
    doReturn( 10l ).when( shuffleReadMetrics ).recordsRead();

    if ( success ) {
      doReturn( "SUCCESS" ).when( taskInfo ).status();
      doReturn( false ).when( taskInfo ).failed();
    } else {
      doReturn( "FAILED" ).when( taskInfo ).status();
      doReturn( true ).when( taskInfo ).failed();
      TaskEndReason taskEndReason = mock( TaskEndReason.class );
      doReturn( taskEndReason ).when( taskEnd ).reason();
      doReturn( "Message error..." ).when( taskEndReason ).toString();
    }
    return taskEnd;
  }

}
