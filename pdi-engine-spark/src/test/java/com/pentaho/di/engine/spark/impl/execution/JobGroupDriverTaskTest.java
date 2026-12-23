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

package com.pentaho.di.engine.spark.impl.execution;

import com.pentaho.di.engine.spark.api.SparkOperation;
import io.reactivex.CompletableObserver;
import org.apache.parquet.Strings;
import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerJobStart;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import java.util.Collections;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Unit tests for JobGroupDriverTask
 * Test the use of Spark JobGroup with and without SparkContext Reuse
 *
 * @author fcamara
 */
@RunWith( MockitoJUnitRunner.class )
public class JobGroupDriverTaskTest {
  private static final String JOBGROUP_DESCRIPTION = "jobDescription";
  private static final String JOBGROUP_ID = "jobGroupID";
  private static final String JOBGROUP_DESCRIPTION2 = "jobDescription2";
  private static final String JOBGROUP_ID2 = "jobGroupID2";
  private static final String JOBGROUP_DESCRIPTION3 = "jobDescription3";
  private static final String JOBGROUP_ID3 = "jobGroupID3";
  private static final String SPARK_JOBGROUP_ID = "spark.jobGroup.id";
  private static final String SPARK_JOBGROUP_DESCRIPTION = "spark.job.description";
  private static final String SPARK_JOBGROUP_INTERRUPTEDONCANCEL = "spark.job.interruptOnCancel";
  private static final String ELEMENT1 = "Element 1";
  private static final String LOCAL = "local";

  @Mock private SparkOperation sparkOperation;
  @Mock private CompletableObserver observer;
  private JavaSparkContext sparkContext;
  private DriverTask driverTask1, driverTask2, driverTask3, driverTask4;
  private JobGroupDriverTask jobGroupDriverTask;
  private String executionJobGroupId = null;
  private String executionJobGroupDescription = null;
  private String executionJobGroupInterruptedOnCancel = null;


  private SparkConf conf() {
    return new SparkConf().setMaster( LOCAL ).set( "spark.driver.host", "localhost" )
      .setAppName( this.getClass().getName() );
  }

  @Before
  public void setUp() {
    sparkContext = new JavaSparkContext( SparkContext.getOrCreate( conf() ) );
    sparkContext.sc().addSparkListener( new SparkListener() {
      @Override public void onJobStart( SparkListenerJobStart jobStart ) {
        executionJobGroupId = jobStart.properties().getProperty( SPARK_JOBGROUP_ID );
        executionJobGroupDescription = jobStart.properties().getProperty( SPARK_JOBGROUP_DESCRIPTION );
        executionJobGroupInterruptedOnCancel = jobStart.properties().getProperty( SPARK_JOBGROUP_INTERRUPTEDONCANCEL );
      }
    } );

    Runnable action = () -> {
      // simple spark execution
      sparkContext.parallelize( Collections.singletonList( ELEMENT1 ) ).count();
    };

    driverTask1 = DriverTask.create( action, sparkOperation );
    driverTask2 = DriverTask.create( action, sparkOperation );
    driverTask3 = DriverTask.create( action, sparkOperation );
    driverTask4 = DriverTask.create( action, sparkOperation );
  }

  private void setJobGroupDriverTask( String jogGroupId, String jobGroupDesc, Boolean interruptOnCancel,
                                      DriverTask driverTask ) {
    // JobGroupDriverTask
    jobGroupDriverTask =
      JobGroupDriverTask.create( sparkContext, jogGroupId, jobGroupDesc, interruptOnCancel, driverTask );

    // Setup observer
    jobGroupDriverTask.subscribe( observer );
  }

  @Test
  public void properties() {
    setJobGroupDriverTask( JOBGROUP_ID, JOBGROUP_DESCRIPTION, Boolean.FALSE, driverTask1 );
    assertEquals( sparkOperation, jobGroupDriverTask.getSparkOperation() );
  }

  private void testJobGroup( String jogGroupId, String jobGroupDesc, boolean interruptOnCancel,
                             DriverTask driverTask ) {
    setJobGroupDriverTask( jogGroupId, jobGroupDesc, interruptOnCancel, driverTask );
    // execute the task
    jobGroupDriverTask.run();

    assertTrue( jobGroupDriverTask.isDone() );

    assertTrue(
      jogGroupId == null ? Strings.isNullOrEmpty( executionJobGroupId ) : jogGroupId.equals( executionJobGroupId ) );
    assertTrue( jobGroupDesc == null ? Strings.isNullOrEmpty( executionJobGroupDescription )
      : jobGroupDesc.equals( executionJobGroupDescription ) );
    assertEquals( Boolean.toString( interruptOnCancel ), executionJobGroupInterruptedOnCancel );
  }

  @Test
  public void testJobGroupWithFalseInterrupt() {
    testJobGroup( JOBGROUP_ID, JOBGROUP_DESCRIPTION, false, driverTask1 );
    sparkContext.close();
  }

  @Test
  public void testJobGroupWithTrueInterrupt() {
    testJobGroup( JOBGROUP_ID, JOBGROUP_DESCRIPTION, true, driverTask1 );
    sparkContext.close();
  }

  @Test
  public void testJobGroupWithNulls() {
    testJobGroup( null, null, false, driverTask1 );
    sparkContext.close();
  }

  @Test
  // test with spark context reuse for different jobs
  public void allTestsInSameContext() {
    testJobGroup( JOBGROUP_ID, JOBGROUP_DESCRIPTION, false, driverTask1 );
    testJobGroup( JOBGROUP_ID2, JOBGROUP_DESCRIPTION2, true, driverTask2 );
    testJobGroup( JOBGROUP_ID3, JOBGROUP_DESCRIPTION3, false, driverTask3 );
    testJobGroup( null, null, false, driverTask4 );
    sparkContext.close();
  }
}
