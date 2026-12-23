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

package com.pentaho.di.engine.spark.impl.subscribers;

import com.google.common.base.Preconditions;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.pentaho.di.engine.spark.api.SparkMapFunctionException;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.FinalOperationEvent;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.execution.DriverTask;
import com.pentaho.di.engine.spark.impl.execution.OperationDependency;
import com.pentaho.di.engine.spark.impl.logger.OperationLogger;
import com.pentaho.di.engine.spark.util.OperationSubjects;
import io.reactivex.observers.DisposableCompletableObserver;
import io.reactivex.subjects.BehaviorSubject;
import io.reactivex.subjects.ReplaySubject;
import io.reactivex.subjects.Subject;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.util.AccumulatorV2;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Hop;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.api.reporting.LogEntry;
import org.pentaho.di.engine.api.reporting.Metrics;
import org.pentaho.di.engine.api.reporting.Status;
import org.pentaho.di.engine.api.reporting.SubTransCreation;
import org.pentaho.di.i18n.BaseMessages;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import static java.util.stream.Collectors.collectingAndThen;
import static java.util.stream.Collectors.partitioningBy;
import static java.util.stream.Collectors.toSet;

public class OperationSubscriber implements Subscriber {
  private static final Class<?> PKG = OperationSubscriber.class;

  private static final String UNEXPECTED_RDD = "OperationSubscriber.UnexpectedRDD";
  private static final String RDD_NOT_SET = "OperationSubscriber.RDDNotSet";
  private static final String ERROR_RDD_NOT_SET = "OperationSubscriber.ErrorRDDNotSet";

  private static final String UNEXPECTED_DATASET = "OperationSubscriber.UnexpectedDataset";

  private final ImmutableMap<SparkOperation, Dataset<Row>> inputs;
  private final ImmutableSet<SparkOperation> expectedOutputs;
  private final ImmutableSet<SparkOperation> expectedErrorOutputs;
  private final Set<SparkOperation> remainingOutput = Sets.newSetFromMap( Maps.newConcurrentMap() );
  private final Set<SparkOperation> remainingErrorOutput = Sets.newSetFromMap( Maps.newConcurrentMap() );
  private final Set<DriverTask> activeTasks;
  private final ImmutableMap<SparkOperation, OperationDependency> targets;
  private final SparkOperation sparkOperation;
  private final Supplier<OperationLogger> opLogger;
  private final Subject<DriverTask> driverTasks;
  private final BehaviorSubject<Status> statusSubject;
  private final BehaviorSubject<Metrics> metricsSubject;
  private SparkSession sparkSession;
  private JavaSparkContext sparkContext;
  private Map<String, AccumulatorV2> accumulators = new HashMap<>();
  private ReplaySubject<LogEntry> loggingSubject;
  private ReplaySubject<SubTransCreation> subTransSubject;
  private MetricsAccumulator metricsAccumulator;

  public OperationSubscriber( Map<SparkOperation, Dataset<Row>> inputs,
                              ImmutableMap<SparkOperation, OperationDependency> targets,
                              Set<DriverTask> activeTasks,
                              SparkOperation sparkOperation,
                              Map<String, AccumulatorV2> accumulators,
                              OperationSubjects subjects,
                              MetricsAccumulator metricsAccumulator ) {
    sparkSession = SparkSession.builder().getOrCreate();
    sparkContext = JavaSparkContext.fromSparkContext( sparkSession.sparkContext() );
    this.inputs = ImmutableMap.copyOf( inputs );
    this.targets = ImmutableMap.copyOf( targets );

    this.sparkOperation = sparkOperation;
    this.accumulators.putAll( accumulators );
    this.metricsAccumulator = metricsAccumulator;

    this.activeTasks = activeTasks;

    this.driverTasks = subjects.driverTasks;
    this.statusSubject = subjects.statusSubject;
    this.metricsSubject = subjects.metricSubject;
    this.loggingSubject = subjects.loggingSubject;
    this.subTransSubject = subjects.subTransSubject;

    this.opLogger = Suppliers.memoize( () -> new OperationLogger( loggingSubject ) );

    expectedOutputs = this.populateExpectedOutputs( Hop.TYPE_NORMAL, remainingOutput );
    expectedErrorOutputs = this.populateExpectedOutputs( Hop.TYPE_ERROR, remainingErrorOutput );
  }

  private ImmutableSet<SparkOperation> populateExpectedOutputs( String hopType,
                                                                Set<SparkOperation> remainingOutputSet ) {
    Map<Boolean, List<OperationDependency>> targetDependencies = targets.values().stream()
      .collect( partitioningBy( dependency -> hopType.equals( dependency.getType() ) ) );

    ImmutableSet<SparkOperation> expectedOutputs = targetDependencies.get( true ).stream()
      .map( OperationDependency::getTo )
      .collect( collectingAndThen( toSet(), ImmutableSet::copyOf ) );

    remainingOutputSet.addAll( expectedOutputs );

    return expectedOutputs;
  }

  @Override public Set<SparkOperation> getExpectedOutputs() {
    return expectedOutputs;
  }

  @Override public Set<SparkOperation> getExpectedErrorOutputs() {
    return expectedErrorOutputs;
  }

  @Override
  @Deprecated
  public Map<SparkOperation, JavaRDD<Row>> getInputs() {
    return inputs.entrySet()
      .stream()
      .collect( Collectors.toMap( Map.Entry::getKey, entry -> entry.getValue().javaRDD() ) );
  }

  @Override
  public Map<SparkOperation, Dataset<Row>> getDatasetInputs() {
    return inputs;
  }

  @Override
  @Deprecated
  public void addOutput( SparkOperation output, CompletableFuture<JavaRDD<Row>> futureValue ) {
    Preconditions
      .checkArgument( targets.containsKey( output ), BaseMessages.getString( PKG, UNEXPECTED_RDD, output ) );
    if ( remainingOutput.remove( output ) ) {
      CompletableFuture<Dataset<Row>> futureDataset = targets.get( output );
      futureValue.whenComplete( ( rowJavaRDD, throwable ) -> {
        Optional.ofNullable( rowJavaRDD )
          .ifPresent( javaRDD ->
            futureDataset.complete( sparkSession.createDataset( javaRDD.rdd(),
              Encoders.javaSerialization( Row.class ) ) ) );
        Optional.ofNullable( throwable )
          .ifPresent( futureDataset::completeExceptionally );
      } );
    }
  }

  @Override
  public void addDatasetOutput( SparkOperation output, CompletableFuture<Dataset<Row>> futureValue ) {
    Preconditions
      .checkArgument( targets.containsKey( output ), BaseMessages.getString( PKG, UNEXPECTED_DATASET, output ) );
    if ( remainingOutput.remove( output ) ) {
      CompletableFuture<Dataset<Row>> futureDataset = targets.get( output );
      futureValue.whenComplete( ( dataset, throwable ) -> {
        Optional.ofNullable( dataset )
          .ifPresent( futureDataset::complete );
        Optional.ofNullable( throwable )
          .ifPresent( futureDataset::completeExceptionally );
      } );
    }
  }

  @Override
  @Deprecated
  public void addErrorOutput( SparkOperation output, CompletableFuture<JavaRDD<Row>> futureValue ) {
    Preconditions
      .checkArgument( targets.containsKey( output ), BaseMessages.getString( PKG, UNEXPECTED_RDD, output ) );
    if ( remainingErrorOutput.remove( output ) ) {
      CompletableFuture<Dataset<Row>> futureDataset = targets.get( output );
      futureValue.whenComplete( ( rowJavaRDD, throwable ) -> {
        Optional.ofNullable( rowJavaRDD )
          .ifPresent( javaRDD ->
            futureDataset.complete( sparkSession.createDataset( javaRDD.rdd(),
              Encoders.javaSerialization( Row.class ) ) ) );
        Optional.ofNullable( throwable ).ifPresent( futureDataset::completeExceptionally );
      } );
    }
  }

  @Override
  public void addErrorDatasetOutput( SparkOperation output, CompletableFuture<Dataset<Row>> futureValue ) {
    Preconditions
      .checkArgument( targets.containsKey( output ), BaseMessages.getString( PKG, UNEXPECTED_DATASET, output ) );
    if ( remainingErrorOutput.remove( output ) ) {
      CompletableFuture<Dataset<Row>> futureDataset = targets.get( output );
      futureValue.whenComplete( ( dataset, throwable ) -> {
        Optional.ofNullable( dataset ).ifPresent( futureDataset::complete );
        Optional.ofNullable( throwable ).ifPresent( futureDataset::completeExceptionally );
      } );
    }
  }

  @Override public void registerDriverAction( Runnable action ) {
    runOnDriver( action );
  }

  @Override public void verifyTargetsSet() {
    Set<String> missing = remainingOutput.stream().map( SparkOperation::getId ).collect( toSet() );
    Preconditions
      .checkState( missing.isEmpty(), BaseMessages.getString( PKG, RDD_NOT_SET, sparkOperation.getId(), missing ) );

    Set<String> missingError = remainingErrorOutput.stream().map( SparkOperation::getId ).collect( toSet() );
    Preconditions
      .checkState( missingError.isEmpty(),
        BaseMessages.getString( PKG, ERROR_RDD_NOT_SET, sparkOperation.getId(), missing ) );
  }

  @Override
  @Deprecated
  public void setOutput( CompletableFuture<JavaRDD<Row>> output ) {
    // Behavior is defined by the number of expected outputs
    if ( getExpectedOutputs().isEmpty() ) {
      // No destination. Add a task to collect result and publish metrics
      output.thenAcceptAsync( this::collectMetrics, this::registerDriverAction );
    } else {
      // If more than one destination, cache to reduce duplication
      // TODO Move caching into addOutput. User may be setting the same RDD to more than one destination
      final CompletableFuture<JavaRDD<Row>> result = output;
      // Copy result to expected outputs
      getExpectedOutputs().forEach( expected -> addOutput( expected, result ) );
    }
  }

  @Override
  public void setDatasetOutput( CompletableFuture<Dataset<Row>> output ) {
    if ( getExpectedOutputs().isEmpty() ) {
      output.thenAcceptAsync( this::collectMetrics, this::registerDriverAction );
    } else {
      final CompletableFuture<Dataset<Row>> result = output;
      getExpectedOutputs().forEach( expected -> addDatasetOutput( expected, result ) );
    }
  }

  @Override
  @Deprecated
  public void setErrorOutput( CompletableFuture<JavaRDD<Row>> output ) {
    // Behavior is defined by the number of expected outputs

    // If more than one destination, cache to reduce duplication
    // TODO Move caching into addOutput. User may be setting the same RDD to more than one destination
    final CompletableFuture<JavaRDD<Row>> result = output;
    // Copy result to expected outputs
    getExpectedErrorOutputs().forEach( expected -> addErrorOutput( expected, result ) );
  }

  @Override
  public void setErrorDatasetOutput( CompletableFuture<Dataset<Row>> output ) {
    final CompletableFuture<Dataset<Row>> result = output;
    getExpectedErrorOutputs().forEach( expected -> addErrorDatasetOutput( expected, result ) );
  }

  private synchronized void runOnDriver( Runnable action ) {
    // Create a new task
    DriverTask task = DriverTask.create( action, sparkOperation );

    // Track until complete
    activeTasks.add( task );
    task.subscribe( new DisposableCompletableObserver() {
      @Override public void onComplete() {
        activeTasks.remove( task );
      }

      @Override public void onError( Throwable e ) {
        // Ignore errors, it wll get picked up later
        onComplete();
      }
    } );

    // Send to subscribers
    driverTasks.onNext( task );
  }

  private void collectMetrics( Dataset<Row> output ) {
    try {
      output.count();
      FinalOperationEvent.sendEvent( sparkContext, sparkOperation.getUUID() );
    } catch ( Exception e ) {
      String uuid = sparkOperation.getUUID();
      if ( e.getCause() instanceof SparkMapFunctionException ) {
        SparkMapFunctionException sparkMapException = (SparkMapFunctionException) e.getCause();
        uuid = sparkMapException.getUuid();
      }
      OperationErrorEvent.sendEvent( sparkContext, uuid, e );
    }
  }

  private void collectMetrics( JavaRDD<Row> output ) {
    // Resolve RDD, get a row count (blocking)
    try {
      output.count();
      //let's send a event to update the total
      FinalOperationEvent.sendEvent( sparkContext, sparkOperation.getUUID() );
    } catch ( Exception e ) {
      OperationErrorEvent.sendEvent( sparkContext, sparkOperation.getUUID(), e );
    }
  }

  @Override public void updateMetrics( UnaryOperator<Metrics> update ) {
    // Get latest metrics (safe because behavior subject with default)
    metricsSubject.firstElement()
      // Apply operator
      .map( update::apply )
      // Send update
      .subscribe( metricsSubject::onNext );
  }

  @Override public Map<String, AccumulatorV2> getAccumulators() {
    return accumulators;
  }


  @Override public OperationLogger getLogger() {
    return this.opLogger.get();
  }

  @Override
  public void initializeContext( ExecutionContext context, Transformation transformation ) {
    SubTransCreation subTransCreation = new SubTransCreation();
    subTransCreation.setContext( context );
    subTransCreation.setTransformation( transformation );
    subTransSubject.onNext( subTransCreation );
  }

  @Override
  public void updateStatus( Status status, String msgError ) {
    switch ( status ) {
      case FAILED:
        activeTasks.forEach( task -> task.cancel( false ) );
        driverTasks.onError( new Throwable( msgError ) );
      default:
        statusSubject.onNext( status );
    }
  }

  @Override
  public synchronized void finalize( Throwable throwable ) {
    if ( throwable == null ) {
      statusSubject.onComplete();
      metricsSubject.onComplete();
      loggingSubject.onComplete();
      driverTasks.onComplete();
    } else {
      // Cancel outstanding tasks
      statusSubject.onNext( Status.FAILED );
      metricsSubject.onComplete();
      loggingSubject.onComplete();
      statusSubject.onComplete();
      activeTasks.forEach( task -> task.cancel( false ) );
      driverTasks.onError( throwable );
    }
  }

  public MetricsAccumulator getMetricsAccumulator() {
    return metricsAccumulator;
  }
}
