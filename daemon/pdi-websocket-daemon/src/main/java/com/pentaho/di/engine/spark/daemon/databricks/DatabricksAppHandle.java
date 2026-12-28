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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * A Databricks one-time run (Jobs API {@code runs/submit}) as a {@link SparkAppHandle}, so the daemon tracks and
 * cancels it like a {@code SparkLauncher} application (CWDI-291). A poller reads the run's state and maps it to
 * {@link SparkAppHandle.State}; {@link #kill()} cancels the run.
 * <p>
 * Mapping (life cycle state, then result state once the run has ended):
 * <ul>
 *   <li>{@code PENDING}, {@code QUEUED}, {@code BLOCKED}, {@code WAITING_FOR_RETRY}: SUBMITTED</li>
 *   <li>{@code RUNNING}, {@code TERMINATING}: RUNNING</li>
 *   <li>{@code TERMINATED} + {@code SUCCESS}: FINISHED</li>
 *   <li>{@code TERMINATED} + {@code CANCELED} / {@code UPSTREAM_CANCELED}, or any end after a cancel: KILLED</li>
 *   <li>any other end ({@code FAILED}, {@code TIMEDOUT}, {@code SUCCESS_WITH_FAILURES}, ...), {@code SKIPPED},
 *       {@code INTERNAL_ERROR}: FAILED</li>
 *   <li>more than {@code maxPollFailures} reads in a row that fail: LOST</li>
 * </ul>
 * An unknown life cycle state keeps the current state, so a value a newer API adds does not end the run here.
 */
public class DatabricksAppHandle implements SparkAppHandle {
  private static final Logger LOG = LoggerFactory.getLogger( DatabricksAppHandle.class );

  static final Set<String> WAITING = Set.of( "PENDING", "QUEUED", "BLOCKED", "WAITING_FOR_RETRY" );
  static final Set<String> ACTIVE = Set.of( "RUNNING", "TERMINATING" );
  static final Set<String> CANCELED = Set.of( "CANCELED", "UPSTREAM_CANCELED" );

  private final long runId;
  private final DatabricksRuns runs;
  private final int maxPollFailures;
  private final List<Listener> listeners = new CopyOnWriteArrayList<>();

  private State state = State.SUBMITTED;
  private Throwable error;
  private boolean cancelRequested;
  private boolean cancelSent;
  private int pollFailures;
  private ScheduledFuture<?> poller;

  /**
   * @param runId           the run ID {@code runs/submit} returned
   * @param maxPollFailures reads in a row that may fail before the run counts as LOST
   */
  public DatabricksAppHandle( long runId, DatabricksRuns runs, int maxPollFailures ) {
    this.runId = runId;
    this.runs = runs;
    this.maxPollFailures = maxPollFailures;
  }

  /** Starts polling on {@code scheduler}: first read at once, then every {@code interval}. */
  public synchronized void startPolling( ScheduledExecutorService scheduler, long interval, TimeUnit unit ) {
    if ( poller == null && !state.isFinal() ) {
      poller = scheduler.scheduleWithFixedDelay( this::poll, 0, interval, unit );
    }
  }

  /** One read of the run's state. Called by the poller; public for tests. */
  public void poll() {
    DatabricksRunStatus status;
    try {
      status = runs.status( runId );
    } catch ( IOException | RuntimeException e ) {
      boolean lost;
      synchronized ( this ) {
        pollFailures++;
        lost = pollFailures > maxPollFailures;
        LOG.warn( "Databricks run {}: reading its state failed ({} in a row): {}", runId, pollFailures, e.toString() );
      }
      if ( lost ) {
        changeState( State.LOST, new IOException( "Databricks run " + runId + ": its state could not be read "
          + pollFailures + " times in a row", e ) );
      }
      return;
    }
    State mapped;
    synchronized ( this ) {
      pollFailures = 0;
      mapped = map( status, cancelRequested );
    }
    if ( mapped == null ) {
      LOG.warn( "Databricks run {}: unknown state {}; keeping {}", runId, status, getState() );
      return;
    }
    changeState( mapped, mapped == State.FAILED
      ? new IOException( "Databricks run " + runId + " failed: " + status ) : null );
  }

  /**
   * The handle state for a run status; null for an unknown life cycle state.
   *
   * @param cancelRequested a cancel was requested here: the run ending any way then counts as KILLED
   */
  static State map( DatabricksRunStatus status, boolean cancelRequested ) {
    String lifeCycle = status.getLifeCycleState();
    if ( WAITING.contains( lifeCycle ) ) {
      return State.SUBMITTED;
    }
    if ( ACTIVE.contains( lifeCycle ) ) {
      return State.RUNNING;
    }
    if ( "TERMINATED".equals( lifeCycle ) ) {
      String result = status.getResultState();
      if ( cancelRequested || CANCELED.contains( result ) ) {
        return State.KILLED;
      }
      return "SUCCESS".equals( result ) ? State.FINISHED : State.FAILED;
    }
    if ( "SKIPPED".equals( lifeCycle ) || "INTERNAL_ERROR".equals( lifeCycle ) ) {
      return cancelRequested ? State.KILLED : State.FAILED;
    }
    return null;
  }

  private void changeState( State next, Throwable cause ) {
    boolean changed;
    synchronized ( this ) {
      if ( state.isFinal() || state == next ) {
        return;
      }
      LOG.info( "Databricks run {}: {} -> {}", runId, state, next );
      state = next;
      if ( cause != null ) {
        error = cause;
      }
      changed = true;
      if ( next.isFinal() ) {
        stopPolling();
      }
    }
    if ( changed ) {
      for ( Listener listener : listeners ) {
        listener.stateChanged( this ); // outside the lock: a listener may call kill() or getState()
      }
    }
  }

  @Override public void addListener( Listener listener ) {
    listeners.add( listener );
  }

  @Override public synchronized State getState() {
    return state;
  }

  @Override public String getAppId() {
    return String.valueOf( runId );
  }

  public long getRunId() {
    return runId;
  }

  /** Databricks has no graceful stop for a JAR task: the same as {@link #kill()}. */
  @Override public void stop() {
    kill();
  }

  /**
   * Cancels the run (once) and reports KILLED. Safe to call again, also from a listener: the daemon's listener calls
   * kill() when it sees KILLED.
   */
  @Override public void kill() {
    boolean send;
    synchronized ( this ) {
      if ( state.isFinal() && state != State.KILLED ) {
        return; // it has ended already
      }
      cancelRequested = true;
      send = !cancelSent;
      cancelSent = true;
    }
    if ( send ) {
      try {
        runs.cancel( runId );
      } catch ( IOException | RuntimeException e ) {
        LOG.warn( "Databricks run {}: cancel failed: {}", runId, e.toString() );
        synchronized ( this ) {
          if ( error == null ) {
            error = e;
          }
        }
      }
    }
    changeState( State.KILLED, null );
  }

  /** Stops polling; the run itself goes on (as SparkAppHandle.disconnect). */
  @Override public synchronized void disconnect() {
    stopPolling();
  }

  private void stopPolling() {
    if ( poller != null ) {
      poller.cancel( false );
      poller = null;
    }
  }

  @Override public synchronized Optional<Throwable> getError() {
    return Optional.ofNullable( error );
  }
}
