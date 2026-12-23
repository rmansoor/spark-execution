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

import com.google.common.base.Preconditions;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.collect.Table;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.LogEntryAccumulator;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.listeners.LoggingAccumSparkListener;
import com.pentaho.di.engine.spark.impl.listeners.LoggingToAccumAdapter;
import com.pentaho.di.engine.spark.impl.listeners.OperationEventListener;
import com.pentaho.di.engine.spark.impl.logger.OperationLogger;
import com.pentaho.di.engine.spark.impl.subscribers.OperationSubscriberFactory;
import com.pentaho.di.engine.spark.util.OperationSubjects;
import com.pentaho.di.engine.spark.util.Util;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.ObservableSource;
import io.reactivex.Observer;
import io.reactivex.schedulers.Schedulers;
import io.reactivex.subjects.BehaviorSubject;
import io.reactivex.subjects.ReplaySubject;
import io.reactivex.subjects.Subject;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.util.AccumulatorV2;
import org.pentaho.di.engine.api.reporting.LogEntry;
import org.pentaho.di.engine.api.reporting.Metrics;
import org.pentaho.di.engine.api.reporting.Status;
import org.pentaho.di.engine.api.reporting.SubTransCreation;
import org.pentaho.di.i18n.BaseMessages;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.stream.Collectors.toList;

/**
 * {@link DriverTask} generator for a single {@link SparkOperation}.
 * <p>
 * Calls {@link SparkOperation#apply(Subscriber)} on subscribe, then validates and sets resulting RDDs
 * for dependent operations
 * <p>
 * Resulting {@link DriverTask}s can be observed. All subscribers will receive all tasks.
 * <p>
 * Created by hudak on 3/7/17.
 */
public class TaskObservable implements ObservableSource<DriverTask> {
  private static final Class<?> PKG = TaskObservable.class;

  //messages
  private static final String TASK_OBSERVABLE_ID = "TaskObservable.TaskObservable";
  private static final String FUTURE_RDD_NEVER_COMPLETED = "TaskObservable.FutureRDDNeverCompleted";
  private static final String OPERATION_INITIALIZED = "TaskObservable.OperationInitialized";

  private final JavaSparkContext sparkContext;

  private final SparkOperation sparkOperation;

  private final ImmutableMap<SparkOperation, OperationDependency> sources;

  private final ImmutableMap<SparkOperation, OperationDependency> targets;

  /**
   * Observable to track driver tasks generated from this operation. It's "Replay" so observers will always get a total
   * view, regardless of when subscribed
   */
  private final Subject<DriverTask> driverTasks = ReplaySubject.create();

  /**
   * Subjects for event reporting.
   */
  private final BehaviorSubject<Status> statusSubject = BehaviorSubject.create();
  private final BehaviorSubject<Metrics> metricsSubject = BehaviorSubject.createDefault( Metrics.empty() );
  private final AtomicBoolean started = new AtomicBoolean();
  private final Set<DriverTask> activeTasks = Sets.newSetFromMap( Maps.newConcurrentMap() );
  MetricsAccumulator metricsAccumulator;
  LoggingToAccumAdapter loggingToAccumAdapter;
  private ReplaySubject<LogEntry> loggingSubject =
    ReplaySubject.createWithTimeAndSize( 30, TimeUnit.SECONDS, Schedulers.trampoline(), 1000 );
  private final Supplier<OperationLogger> opLogger =
    Suppliers.memoize( () -> new OperationLogger( loggingSubject ) );
  private ReplaySubject<SubTransCreation> subTransSubject =
    ReplaySubject.createWithTimeAndSize( 30, TimeUnit.SECONDS, Schedulers.trampoline(), 1000 );
  private Map<String, AccumulatorV2> accumulators = new HashMap<>();

  private TaskObservable( JavaSparkContext sparkContext, SparkOperation sparkOperation,
                          Map<SparkOperation, OperationDependency> sources,
                          Map<SparkOperation, OperationDependency> targets,
                          LoggingToAccumAdapter loggingToAccumAdapter,
                          Map<String, AccumulatorV2<?, ?>> accumulators,
                          MetricsAccumulator metricsAccumulator ) {
    this.sparkContext = sparkContext;
    this.sparkOperation = sparkOperation;
    this.sources = ImmutableMap.copyOf( sources );
    this.targets = ImmutableMap.copyOf( targets );

    // Copy in accumulators from Transformation level
    this.loggingToAccumAdapter = loggingToAccumAdapter;
    this.accumulators.putAll( accumulators );
    this.metricsAccumulator = metricsAccumulator;
  }

  public static TaskObservable create( JavaSparkContext sparkContext, SparkOperation sparkOperation,
                                       Table<SparkOperation, SparkOperation, OperationDependency> dependencyTable,
                                       LoggingToAccumAdapter loggingToAccumAdapter,
                                       Map<String, AccumulatorV2<?, ?>> accumulators,
                                       MetricsAccumulator metricsAccumulator ) {
    Map<SparkOperation, OperationDependency> sources = dependencyTable.column( sparkOperation );
    Map<SparkOperation, OperationDependency> targets = dependencyTable.row( sparkOperation );
    return new TaskObservable( sparkContext, sparkOperation, sources, targets, loggingToAccumAdapter, accumulators,
      metricsAccumulator );
  }

  public SparkOperation getSparkOperation() {
    return sparkOperation;
  }

  ImmutableSet<SparkOperation> getSources() {
    return sources.keySet();
  }

  ImmutableSet<SparkOperation> getTargets() {
    return targets.keySet();
  }

  public Observable<Status> getStatus() {
    return statusSubject.takeUntil( Status::isFinal );
  }

  public Observable<Metrics> getMetrics() {
    return metricsSubject
      // Observe metrics until work for this operation is complete
      .takeUntil( driverTasks.ignoreElements().toObservable() )
      // For late subscribers
      .switchIfEmpty( Observable.fromCallable( metricsSubject::getValue ) );
  }

  public Observable<LogEntry> getLogging() {
    // Make sure we have an Operation logging accum
    accumulators.computeIfAbsent( SparkEngineContext.OP_LOGGING_ACCUM, s -> {
      LogEntryAccumulator logEntryAccumulator =
        LogEntryAccumulator
          .getOperationLogging( sparkContext, loggingSubject, loggingToAccumAdapter, sparkOperation.getId() );
      sparkContext.sc().addSparkListener( new LoggingAccumSparkListener( logEntryAccumulator ) );
      return logEntryAccumulator.getAccumulator();
    } );
    return loggingSubject;
  }

  public Observable<SubTransCreation> getSubTransCreation() {
    return subTransSubject;
  }

  @Override public String toString() {
    return BaseMessages.getString( PKG, TASK_OBSERVABLE_ID, sparkOperation.getId() );
  }

  @Override public void subscribe( Observer<? super DriverTask> observer ) {
    // On first subscription
    if ( started.compareAndSet( false, true ) ) {
      statusSubject.onNext( Status.RUNNING );
      // When all sources are resolved, apply the operation
      Util.invertMap( sources )
        .thenApply( map -> OperationSubscriberFactory.create( map, targets, activeTasks, sparkOperation, accumulators,
          new OperationSubjects( statusSubject, metricsSubject, loggingSubject, subTransSubject, driverTasks ),
          metricsAccumulator ) )
        .thenAccept( this::applyOperation );
    }

    driverTasks.subscribe( observer );
  }

  /**
   * Run {@link SparkOperation#apply(Subscriber)}. Set resulting RDDs and publish driver tasks
   */
  private CompletableFuture<Void> applyOperation( Subscriber subscriber ) {
    //create a rdd event listener for this operation
    OperationEventListener
      rddEventListener =
      new OperationEventListener( sparkContext, subscriber, sparkOperation, metricsAccumulator, loggingToAccumAdapter );
    //adding spark event listener for this operation
    sparkContext.sc().addSparkListener( rddEventListener );

    //setting Dataset name with the operation uuid
    //this way we are able to relate this operation with spark stage information
    if ( subscriber.getDatasetInputs() != null && !subscriber.getDatasetInputs().isEmpty() ) {
      subscriber.getDatasetInputs().forEach( ( k, v ) -> v.alias( sparkOperation.getUUID() ) );
    }

    // Apply operation to subscriber
    try {
      sparkOperation.apply( subscriber );
      // BACKLOG-21061, BACKLOG-21759 - log operation initialization messages
      Util.getOperationLogger( subscriber ).basic( BaseMessages.getString( PKG, OPERATION_INITIALIZED,
        sparkOperation.getId() ) );
    } catch ( Exception e ) {
      OperationErrorEvent.sendEvent( sparkContext, sparkOperation.getUUID(), e );
    }

    // Verify that all outputs have been accounted for (may not yet be complete)
    return Completable.fromRunnable( subscriber::verifyTargetsSet )
      // Wait for all outstanding tasks to complete
      .andThen( tasksDone() )
      // Verify that all target RDDs have been resolved
      .andThen( Completable.fromRunnable( this::verifyTargetsResolved ) )
      .to( Util::completableFuture );
  }

  /**
   * If no tasks are active, report done. NOTE: this is only safe to call after sparkOperation.apply()
   *
   * @return No more active tasks
   */
  private Completable tasksDone() {
    if ( activeTasks.isEmpty() ) {
      return Completable.complete();
    } else {
      // Otherwise, wait for active to finish then recheck
      return Completable.merge( activeTasks ).andThen( Completable.defer( this::tasksDone ) );
    }
  }

  /**
   * Verify that all results have been resolved, no more work is expected
   *
   * @throws IllegalStateException not all target futures have been completed
   */
  private void verifyTargetsResolved() {
    List<String> unresolved = targets.entrySet().stream()
      .filter( entry -> !entry.getValue().isDone() )
      .map( entry -> entry.getKey().getId() )
      .collect( toList() );
    Preconditions.checkState( unresolved.isEmpty(),
      BaseMessages.getString( PKG, FUTURE_RDD_NEVER_COMPLETED, sparkOperation.getId(), unresolved ) );
  }
}
