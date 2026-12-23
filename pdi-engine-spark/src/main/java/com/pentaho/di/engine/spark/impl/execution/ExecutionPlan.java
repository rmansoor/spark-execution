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
import com.google.common.collect.HashBasedTable;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableTable;
import com.google.common.collect.Maps;
import com.google.common.collect.Table;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.listeners.LoggingToAccumAdapter;
import io.reactivex.Observable;
import io.reactivex.observables.ConnectableObservable;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.util.AccumulatorV2;
import org.pentaho.di.core.logging.KettleLogStore;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.model.Hop;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.reporting.Status;
import org.pentaho.di.i18n.BaseMessages;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * An observable of things to do, generated from sparkOperations
 * <p>
 * <p>
 * Created by hudak on 3/2/17.
 */
public class ExecutionPlan {

  private final ImmutableMap<String, TaskObservable> sparkOperations;
  private final ImmutableTable<SparkOperation, SparkOperation, OperationDependency> dependencyTable;
  private final ConnectableObservable<DriverTask> driverTasks;

  ExecutionPlan( Map<String, TaskObservable> sparkOperations,
                 ImmutableTable<SparkOperation, SparkOperation, OperationDependency> dependencyTable ) {
    this.sparkOperations = ImmutableMap.copyOf( sparkOperations );
    this.dependencyTable = ImmutableTable.copyOf( dependencyTable );
    driverTasks = Observable.merge( sparkOperations.values() ).publish();
  }

  /**
   * Get tasks to run on the driver, by source operation
   *
   * @return ImmutableMap
   */
  public ImmutableMap<String, TaskObservable> getMaterializedOperations() {
    return sparkOperations;
  }

  public ImmutableTable<SparkOperation, SparkOperation, OperationDependency> getDependencyTable() {
    return dependencyTable;
  }

  public ConnectableObservable<DriverTask> getDriverTasks() {
    return driverTasks;
  }

  public Observable<Status> getStatus() {
    return driverTasks
      .materialize()
      .map( notification -> {
        if ( notification.isOnComplete() ) {
          return Status.FINISHED;
        } else if ( notification.isOnError() ) {
          return Status.FAILED;
        } else {
          return Status.RUNNING;
        }
      } )
      .distinctUntilChanged()
      .takeUntil( Status::isFinal );
  }

  public static class Builder {
    //messages
    private static final String DUPLICATED_SPARK_OPERATION = "ExecutionPlan.DuplicatedSparkOperation";
    private static final String CREATING_RUN_PLAN = "ExecutionPlan.CreatingRunPlan";
    private static final String OPERATIONS_REFERENCED_BUT_NOT_DEFINED =
      "ExecutionPlan.OperationsReferencedButNotDefined";
    private static Class<?> PKG = ExecutionPlan.class;
    private static LogChannelInterface logChannel =
      KettleLogStore.getLogChannelInterfaceFactory().create( ExecutionPlan.class );
    private final Map<String, SparkOperation> sparkOperations = Maps.newHashMap();
    private final Table<String, String, String> depGraph = HashBasedTable.create();
    private final Map<String, AccumulatorV2<?, ?>> accumulators = Maps.newHashMap();
    private JavaSparkContext sparkContext;
    private LoggingToAccumAdapter loggingToAccumAdapter;
    private Map<String, MetricsAccumulator> metricAccumulators;

    public Builder( JavaSparkContext javaSparkContext ) {
      this.sparkContext = javaSparkContext;
    }

    public Builder add( Collection<? extends Operation> operations,
                        Function<? super Operation, ? extends SparkOperation> compiler ) {
      operations.forEach( operation -> add( operation, compiler ) );
      return this;
    }

    public Builder add( Operation operation, Function<? super Operation, ? extends SparkOperation> compiler ) {
      // Compile spark operation
      add( compiler.apply( operation ) );

      // Add wiring from logical model
      Stream.of( operation.getHopsIn(), operation.getHopsOut() )
        .flatMap( List::stream )
        .forEach( this::addDependency );
      return this;
    }

    public Builder add( SparkOperation sparkOperation ) {
      String id = Objects.requireNonNull( sparkOperation.getId() );
      Preconditions
        .checkState( !sparkOperations.containsKey( id ), BaseMessages.getString( PKG, DUPLICATED_SPARK_OPERATION ),
          id );
      sparkOperations.put( id, sparkOperation );
      return this;
    }

    public Builder addDependency( String from, String to, String type ) {
      depGraph.put( from, to, type );
      return this;
    }

    public Builder addDependency( Hop hop ) {
      return addDependency( hop.getFrom().getId(), hop.getTo().getId(), hop.getType() );
    }

    public Builder addKettleLogListener( LoggingToAccumAdapter loggingToAccumAdapter ) {
      this.loggingToAccumAdapter = loggingToAccumAdapter;
      return this;
    }

    public Builder addAccumulator( String key, AccumulatorV2<?, ?> accumulator ) {
      accumulators.put( key, accumulator );
      return this;
    }

    public Builder metricAccumulators( Map<String, MetricsAccumulator> metricAccumulators ) {
      this.metricAccumulators = metricAccumulators;
      return this;
    }

    // TODO define inject(String, String, SparkOperation) add a mid-stream operation

    public ExecutionPlan build( JavaSparkContext sparkContext ) {
      logChannel.logDebug( BaseMessages.getString( PKG, CREATING_RUN_PLAN ) );
      // Verify that all referenced operations exist
      Set<String> undefined = Stream.of( depGraph.columnKeySet(), depGraph.rowKeySet() )
        .flatMap( Collection::stream )
        .filter( id -> !sparkOperations.containsKey( id ) )
        .collect( Collectors.toSet() );
      Preconditions
        .checkState( undefined.isEmpty(), BaseMessages.getString( PKG, OPERATIONS_REFERENCED_BUT_NOT_DEFINED ),
          undefined
        );

      // Resolve all dependencies
      ImmutableTable<SparkOperation, SparkOperation, OperationDependency> dependencyTable = depGraph.cellSet().stream()
        .map( cell -> {
          SparkOperation from = sparkOperations.get( cell.getRowKey() );
          SparkOperation to = sparkOperations.get( cell.getColumnKey() );
          OperationDependency operationDependency = new OperationDependency( from, to, cell.getValue() );
          return ImmutableTable.of( from, to, operationDependency );
        } )
        .collect(
          ImmutableTable::<SparkOperation, SparkOperation, OperationDependency>builder,
          ImmutableTable.Builder::putAll,
          ( left, right ) -> left.putAll( right.build() )
        )
        .build();

      // TODO check for cycles?

      // Create observables for each operation
      Map<String, TaskObservable> taskObservables = sparkOperations.keySet().stream().collect( Collectors.toMap(
        id -> id,
        id -> TaskObservable
          .create( sparkContext, sparkOperations.get( id ), dependencyTable, loggingToAccumAdapter, accumulators,
            getMetricAccumulator( sparkContext, id ) ) )
      );

      return new ExecutionPlan( taskObservables, dependencyTable );
    }

    private MetricsAccumulator getMetricAccumulator( JavaSparkContext sparkContext, String id ) {
      if ( !metricAccumulators.containsKey( id ) ) {
        metricAccumulators.put( id, new MetricsAccumulator( sparkContext, id ) );
      }
      return metricAccumulators.get( id );
    }
  }

}
