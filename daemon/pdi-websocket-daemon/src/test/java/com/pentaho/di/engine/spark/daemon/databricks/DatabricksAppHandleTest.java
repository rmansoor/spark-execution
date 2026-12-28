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

package com.pentaho.di.engine.spark.daemon.databricks;

import org.apache.spark.launcher.SparkAppHandle;
import org.apache.spark.launcher.SparkAppHandle.State;
import org.junit.Test;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class DatabricksAppHandleTest {

  /** Answers runs/get with the statuses queued in order (repeating the last), records cancels. */
  static class FakeRuns implements DatabricksRuns {
    final Deque<Object> answers = new ArrayDeque<>();
    Object last;
    int cancels;

    FakeRuns then( String lifeCycle, String result ) {
      answers.add( new DatabricksRunStatus( lifeCycle, result, result == null ? "" : "run " + result ) );
      return this;
    }

    FakeRuns thenFail() {
      answers.add( new IOException( "HTTP 503" ) );
      return this;
    }

    @Override public DatabricksRunStatus status( long runId ) throws IOException {
      Object next = answers.isEmpty() ? last : answers.poll();
      last = next;
      if ( next instanceof IOException ) {
        throw (IOException) next;
      }
      return (DatabricksRunStatus) next;
    }

    @Override public void cancel( long runId ) {
      cancels++;
    }

    @Override public long submit( com.fasterxml.jackson.databind.JsonNode request ) {
      throw new UnsupportedOperationException();
    }
  }

  private static List<State> record( SparkAppHandle handle ) {
    List<State> seen = new ArrayList<>();
    handle.addListener( new SparkAppHandle.Listener() {
      @Override public void stateChanged( SparkAppHandle h ) {
        seen.add( h.getState() );
      }

      @Override public void infoChanged( SparkAppHandle h ) {
      }
    } );
    return seen;
  }

  private static DatabricksRunStatus s( String lifeCycle, String result ) {
    return new DatabricksRunStatus( lifeCycle, result, null );
  }

  @Test
  public void everyLifeCycleAndResultStateOfTheApiIsMapped() {
    for ( String waiting : new String[] { "PENDING", "QUEUED", "BLOCKED", "WAITING_FOR_RETRY" } ) {
      assertEquals( waiting, State.SUBMITTED, DatabricksAppHandle.map( s( waiting, null ), false ) );
    }
    assertEquals( State.RUNNING, DatabricksAppHandle.map( s( "RUNNING", null ), false ) );
    assertEquals( State.RUNNING, DatabricksAppHandle.map( s( "TERMINATING", null ), false ) );
    assertEquals( State.FINISHED, DatabricksAppHandle.map( s( "TERMINATED", "SUCCESS" ), false ) );
    assertEquals( State.KILLED, DatabricksAppHandle.map( s( "TERMINATED", "CANCELED" ), false ) );
    assertEquals( State.KILLED, DatabricksAppHandle.map( s( "TERMINATED", "UPSTREAM_CANCELED" ), false ) );
    for ( String failed : new String[] { "FAILED", "TIMEDOUT", "SUCCESS_WITH_FAILURES", "UPSTREAM_FAILED",
      "MAXIMUM_CONCURRENT_RUNS_REACHED", "EXCLUDED", "DISABLED" } ) {
      assertEquals( failed, State.FAILED, DatabricksAppHandle.map( s( "TERMINATED", failed ), false ) );
    }
    assertEquals( State.FAILED, DatabricksAppHandle.map( s( "SKIPPED", null ), false ) );
    assertEquals( State.FAILED, DatabricksAppHandle.map( s( "INTERNAL_ERROR", null ), false ) );
    assertNull( "unknown: keep the current state", DatabricksAppHandle.map( s( "SOMETHING_NEW", null ), false ) );
  }

  @Test
  public void anEndAfterACancelIsKilledWhateverTheResult() {
    assertEquals( State.KILLED, DatabricksAppHandle.map( s( "TERMINATED", "FAILED" ), true ) );
    assertEquals( State.KILLED, DatabricksAppHandle.map( s( "TERMINATED", "SUCCESS" ), true ) );
    assertEquals( State.KILLED, DatabricksAppHandle.map( s( "INTERNAL_ERROR", null ), true ) );
    assertEquals( "still running", State.RUNNING, DatabricksAppHandle.map( s( "TERMINATING", null ), true ) );
  }

  @Test
  public void aRunThatSucceedsReportsEachStateOnceAndStopsPolling() {
    FakeRuns runs = new FakeRuns().then( "PENDING", null ).then( "RUNNING", null ).then( "RUNNING", null )
      .then( "TERMINATED", "SUCCESS" );
    DatabricksAppHandle handle = new DatabricksAppHandle( 42, runs, 3 );
    List<State> seen = record( handle );
    for ( int i = 0; i < 6; i++ ) {
      handle.poll();
    }
    assertEquals( List.of( State.RUNNING, State.FINISHED ), seen );
    assertEquals( State.FINISHED, handle.getState() );
    assertFalse( handle.getError().isPresent() );
    assertEquals( "42", handle.getAppId() );
  }

  @Test
  public void aFailedRunCarriesTheStateMessage() {
    DatabricksAppHandle handle = new DatabricksAppHandle( 7, new FakeRuns().then( "TERMINATED", "FAILED" ), 3 );
    handle.poll();
    assertEquals( State.FAILED, handle.getState() );
    assertTrue( handle.getError().get().getMessage(), handle.getError().get().getMessage().contains( "run FAILED" ) );
  }

  @Test
  public void killCancelsOnceReportsKilledAndIsSafeToCallAgainFromAListener() {
    FakeRuns runs = new FakeRuns().then( "RUNNING", null ).then( "TERMINATED", "CANCELED" );
    DatabricksAppHandle handle = new DatabricksAppHandle( 9, runs, 3 );
    List<State> seen = new ArrayList<>();
    // as the daemon's listener in RequestServerEndpoint: it calls kill() when it sees KILLED
    handle.addListener( new SparkAppHandle.Listener() {
      @Override public void stateChanged( SparkAppHandle h ) {
        seen.add( h.getState() );
        if ( h.getState() == State.KILLED ) {
          h.kill();
        }
      }

      @Override public void infoChanged( SparkAppHandle h ) {
      }
    } );
    handle.poll();
    handle.kill();
    handle.kill();
    handle.poll();
    assertEquals( 1, runs.cancels );
    assertEquals( List.of( State.RUNNING, State.KILLED ), seen );
    assertEquals( State.KILLED, handle.getState() );
  }

  @Test
  public void killAfterTheRunEndedDoesNothing() {
    FakeRuns runs = new FakeRuns().then( "TERMINATED", "SUCCESS" );
    DatabricksAppHandle handle = new DatabricksAppHandle( 3, runs, 3 );
    handle.poll();
    handle.kill();
    assertEquals( 0, runs.cancels );
    assertEquals( State.FINISHED, handle.getState() );
  }

  @Test
  public void readsThatFailBeyondTheLimitMakeTheRunLostAndASuccessResetsTheCount() {
    FakeRuns runs = new FakeRuns().thenFail().thenFail().then( "RUNNING", null ).thenFail().thenFail().thenFail()
      .thenFail();
    DatabricksAppHandle handle = new DatabricksAppHandle( 5, runs, 3 );
    List<State> seen = record( handle );
    for ( int i = 0; i < 7; i++ ) {
      handle.poll();
    }
    assertEquals( List.of( State.RUNNING, State.LOST ), seen );
    assertTrue( handle.getError().get().getMessage().contains( "could not be read 4 times in a row" ) );
  }

  @Test
  public void anUnknownStateKeepsTheCurrentOne() {
    DatabricksAppHandle handle = new DatabricksAppHandle( 6,
      new FakeRuns().then( "RUNNING", null ).then( "SOMETHING_NEW", null ), 3 );
    handle.poll();
    handle.poll();
    assertEquals( State.RUNNING, handle.getState() );
  }

  @Test
  public void thePollerStopsWhenTheRunEnds() throws Exception {
    FakeRuns runs = new FakeRuns().then( "RUNNING", null ).then( "TERMINATED", "SUCCESS" );
    DatabricksAppHandle handle = new DatabricksAppHandle( 8, runs, 3 );
    ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    try {
      handle.startPolling( scheduler, 10, TimeUnit.MILLISECONDS );
      for ( int i = 0; i < 200 && handle.getState() != State.FINISHED; i++ ) {
        Thread.sleep( 10 );
      }
      assertEquals( State.FINISHED, handle.getState() );
    } finally {
      scheduler.shutdownNow();
    }
  }
}
