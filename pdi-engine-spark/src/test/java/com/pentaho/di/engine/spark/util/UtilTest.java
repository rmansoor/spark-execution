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

package com.pentaho.di.engine.spark.util;

import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.CustomCollectionAccumulator;
import com.pentaho.di.engine.spark.impl.listeners.LoggingToAccumAdapter;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.subjects.PublishSubject;
import org.apache.spark.util.AccumulatorV2;
import org.junit.Assert;
import org.junit.Test;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.engine.api.reporting.LogEntry;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

/**
 * Created by hudak on 3/30/17.
 */
public class UtilTest {
  @Test
  public void singleToCompletableFuture() throws Exception {
    assertThat( Single.just( 42 ).to( Util::completableFuture ).join(), is( 42 ) );

    RuntimeException expected = new RuntimeException( "expected" );
    CompletableFuture<Object> error = Single.error( expected ).to( Util::completableFuture );
    assertTrue( error.isCompletedExceptionally() );
    error.whenComplete( ( value, throwable ) -> {
      assertThat( value, nullValue() );
      assertThat( throwable, is( expected ) );
    } );

    PublishSubject<Object> subject = PublishSubject.create();
    CompletableFuture<Object> future = subject.singleOrError().to( Util::completableFuture );

    assertTrue( subject.hasObservers() );

    future.cancel( false );
    assertFalse( subject.hasObservers() );
  }

  @Test
  public void completableToCompletableFuture() throws Exception {
    assertThat( Completable.complete().to( Util::completableFuture ).join(), nullValue() );

    RuntimeException expected = new RuntimeException( "expected" );
    CompletableFuture<Void> error = Completable.error( expected ).to( Util::completableFuture );
    assertTrue( error.isCompletedExceptionally() );
    error.whenComplete( ( value, throwable ) -> {
      assertThat( value, nullValue() );
      assertThat( throwable, is( expected ) );
    } );

    PublishSubject<Object> subject = PublishSubject.create();
    CompletableFuture<Void> future = subject.ignoreElements().to( Util::completableFuture );

    assertTrue( subject.hasObservers() );

    future.cancel( false );
    assertFalse( subject.hasObservers() );
  }


  @Test
  public void testSetLogAccumulators() throws Exception {
    KettleEnvironment.init();
    FunctionLogger transLogger = mock( FunctionLogger.class );
    FunctionLogger operationLogger = mock( FunctionLogger.class );
    CustomCollectionAccumulator<LogEntry> transLogEntries = new CustomCollectionAccumulator<>();
    CustomCollectionAccumulator<LogEntry> operationsLogEntries = new CustomCollectionAccumulator<>();
    doReturn( transLogEntries ).when( transLogger ).getAccumulator();
    doReturn( operationsLogEntries ).when( operationLogger ).getAccumulator();

    LoggingToAccumAdapter loggingToAccumAdapter =
      Util.setLogAccumulators( "OperationId", transLogger, operationLogger );

    Assert.assertEquals( transLogEntries, loggingToAccumAdapter.getTransLoggingAccumulator() );
    Assert.assertEquals( operationsLogEntries, loggingToAccumAdapter.getAccumulator( "OperationId" ) );
  }

  @Test
  public void testGetTransformationLogger() {
    testLogger( SparkEngineContext.TRANS_LOGGING_ACCUM );
  }

  @Test
  public void testGetFunctionLogger() {
    testLogger( SparkEngineContext.OP_LOGGING_ACCUM );
  }

  private void testLogger( String loggerName ) {
    Subscriber subscriber = mock( Subscriber.class );
    CustomCollectionAccumulator<LogEntry> collectionAccumulator = new CustomCollectionAccumulator<>();
    Map<String, AccumulatorV2> accumulators = new HashMap<>();
    accumulators.put( loggerName, collectionAccumulator );
    doReturn( accumulators ).when( subscriber ).getAccumulators();
    if ( SparkEngineContext.TRANS_LOGGING_ACCUM.equals( loggerName ) ) {
      assertEquals( collectionAccumulator, Util.getTransformationLogger( subscriber ).getAccumulator() );
    } else {
      assertEquals( collectionAccumulator, Util.getOperationLogger( subscriber ).getAccumulator() );
    }
  }
}
