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

import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.CustomCollectionAccumulator;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.logging.KettleLoggingEvent;
import org.pentaho.di.core.logging.LogLevel;
import org.pentaho.di.core.logging.LogMessageInterface;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Created by fcamara on 6/14/2017.
 */
@RunWith( MockitoJUnitRunner.class ) public class LogginToAccumAdapterTest {
  private static final String CHANNEL_ID = "channel_identifier";
  LoggingToAccumAdapter loggingToAccumAdapter = new LoggingToAccumAdapter( CHANNEL_ID );
  @Mock private CustomCollectionAccumulator transfAccum;
  @Mock private CustomCollectionAccumulator operationAccum;
  @Mock private KettleLoggingEvent kettleLoggingEvent;

  @Before
  public void before() {
    //let's clean the accumulators
    loggingToAccumAdapter.addTransLoggingAccumulator( null );
    loggingToAccumAdapter.addAccumulator( "OperationId", null );
    doReturn( LogLevel.DEBUG ).when( kettleLoggingEvent ).getLevel();
    doReturn( System.currentTimeMillis() ).when( kettleLoggingEvent ).getTimeStamp();
  }

  @Test
  public void testTransLogging() {
    addAccumulators();
    doReturn( getMessage( SparkEngineContext.TRANS_LOGGING_ACCUM ) ).when( kettleLoggingEvent ).getMessage();
    loggingToAccumAdapter.eventAdded( kettleLoggingEvent );
    verify( transfAccum, times( 1 ) ).add( any() );
  }

  @Test
  public void testTransLoggingNullSubject() {
    addAccumulators();
    doReturn( getMessage( null ) ).when( kettleLoggingEvent ).getMessage();
    loggingToAccumAdapter.eventAdded( kettleLoggingEvent );
    verify( transfAccum, times( 1 ) ).add( any() );
  }

  @Test
  public void testTransLoggingInvalidOperation() {
    addAccumulators();
    doReturn( getMessage( "No existing Operation" ) ).when( kettleLoggingEvent ).getMessage();
    loggingToAccumAdapter.eventAdded( kettleLoggingEvent );
    // with BACKLOG-21049 can't add to transformation accumulator if the operation accumulator isn't found
    verify( transfAccum, never() ).add( any() );
    verify( operationAccum, never() ).add( any() );
  }

  @Test
  public void testOperationLogging() {
    addAccumulators();
    doReturn( getMessage( "operationIdNotFound" ) ).when( kettleLoggingEvent ).getMessage();
    loggingToAccumAdapter.eventAdded( kettleLoggingEvent );
    // with BACKLOG-21049 can't add to transformation accumulator if the operation accumulator isn't found
    verify( transfAccum, never() ).add( any() );
    verify( operationAccum, never() ).add( any() );
  }

  @Test
  public void testNullAccumulators() {
    loggingToAccumAdapter.cleanAccumulators();
    loggingToAccumAdapter.eventAdded( kettleLoggingEvent );
    verify( transfAccum, never() ).add( any() );
  }

  @Test
  public void testEmptySubject() {
    addAccumulators();
    doReturn( getMessage( "" ) ).when( kettleLoggingEvent ).getMessage();
    loggingToAccumAdapter.eventAdded( kettleLoggingEvent );

    verify( transfAccum, times( 1 ) ).add( any() );
  }

  @Test
  public void testNoTransfLogging() {
    loggingToAccumAdapter.addAccumulator( "OperationId", operationAccum );
    doReturn( getMessage( "" ) ).when( kettleLoggingEvent ).getMessage();
    loggingToAccumAdapter.eventAdded( kettleLoggingEvent );

    verify( transfAccum, never() ).add( any() );
  }

  @Test
  public void testNoTransfLoggingAndInvalidOp() {
    loggingToAccumAdapter.addAccumulator( "OperationId", operationAccum );
    doReturn( getMessage( "Invalid Operation" ) ).when( kettleLoggingEvent ).getMessage();
    loggingToAccumAdapter.eventAdded( kettleLoggingEvent );

    verify( transfAccum, never() ).add( any() );
  }

  @Test
  public void testNoTransfLoggingAndNullSubject() {
    loggingToAccumAdapter.addAccumulator( "OperationId", operationAccum );
    doReturn( getMessage( null ) ).when( kettleLoggingEvent ).getMessage();
    loggingToAccumAdapter.eventAdded( kettleLoggingEvent );

    verify( transfAccum, never() ).add( any() );
  }

  @Test
  public void testAddindAccumulators() {
    loggingToAccumAdapter.addTransLoggingAccumulator( transfAccum );
    loggingToAccumAdapter.addAccumulator( "OperationId", operationAccum );

    Assert.assertEquals( transfAccum, loggingToAccumAdapter.getTransLoggingAccumulator() );
    Assert.assertEquals( operationAccum, loggingToAccumAdapter.getAccumulator( "OperationId" ) );

    Assert.assertEquals( transfAccum,
      loggingToAccumAdapter.getAccumulators().get( SparkEngineContext.TRANS_LOGGING_ACCUM ) );
    Assert.assertEquals( operationAccum, loggingToAccumAdapter.getAccumulators().get( "OperationId" ) );
  }

  @Test
  public void testNullChannelID() {
    LoggingToAccumAdapter loggingToAccumAdapter = new LoggingToAccumAdapter();

    addAccumulators();
    loggingToAccumAdapter.eventAdded( kettleLoggingEvent );
    verify( transfAccum, never() ).add( any() );
  }

  @Test
  public void testDiffChannelID() {
    LoggingToAccumAdapter loggingToAccumAdapter = new LoggingToAccumAdapter( CHANNEL_ID + "diff" );

    addAccumulators();
    loggingToAccumAdapter.eventAdded( kettleLoggingEvent );
    verify( transfAccum, never() ).add( any() );
  }

  private void addAccumulators() {
    loggingToAccumAdapter.addTransLoggingAccumulator( transfAccum );
    loggingToAccumAdapter.addAccumulator( "OperationId", operationAccum );
  }

  private LogMessageInterface getMessage( String subject ) {
    return new LogMessageInterface() {
      @Override public String getLogChannelId() {
        return CHANNEL_ID;
      }

      @Override public String getMessage() {
        return "message";
      }

      @Override public LogLevel getLevel() {
        return null;
      }

      @Override public String getSubject() {
        return subject;
      }

      @Override public String getCopy() {
        return null;
      }

      @Override public Object[] getArguments() {
        return new Object[ 0 ];
      }
    };
  }
}
