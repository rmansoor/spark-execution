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
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

/**
 * Created by hudak on 3/8/17.
 */
@RunWith( MockitoJUnitRunner.class )
public class DriverTaskTest {
  @Mock Runnable action;
  @Mock SparkOperation sparkOperation;
  @Mock CompletableObserver observer;
  DriverTask driverTask;

  @Before
  public void setUp() throws Exception {
    driverTask = DriverTask.create( action, sparkOperation );

    // Setup observer
    driverTask.subscribe( observer );
    verify( observer ).onSubscribe( any() );
    verifyNoMoreInteractions( observer );
  }

  @Test
  public void properties() throws Exception {

    assertEquals( sparkOperation, driverTask.getSparkOperation() );
  }

  @Test
  public void runToCompletion() {
    assertFalse( driverTask.isDone() );

    driverTask.run();
    verify( action ).run();

    assertTrue( driverTask.isDone() );
    verify( observer ).onComplete();
  }

  @Test
  public void runWithException() {
    RuntimeException expected = new RuntimeException( "Expected" );
    doThrow( expected ).when( action ).run();

    driverTask.run();
    assertTrue( driverTask.isDone() );

    verify( observer ).onError( same( expected ) );
  }
}
