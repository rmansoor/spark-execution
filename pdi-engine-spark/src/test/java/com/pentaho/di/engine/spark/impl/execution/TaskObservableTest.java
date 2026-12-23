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

import com.google.common.collect.HashBasedTable;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Table;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.FinalOperationEvent;
import com.pentaho.di.engine.spark.impl.listeners.LoggingToAccumAdapter;
import com.pentaho.di.engine.spark.spi.KettleRow;
import io.reactivex.Observable;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.di.engine.api.model.Hop;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.reporting.Metrics;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasProperty;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Created by hudak on 3/8/17.
 */
@RunWith( MockitoJUnitRunner.class )
public class TaskObservableTest extends AbstractSparkTest {
  private static final String OPERATION_ID = "TEST_OPERATION";
  @Mock private SparkOperation sparkOperation;

  private Consumer<Subscriber> onApply;
  private TaskObservable taskObservable;
  private Table<SparkOperation, SparkOperation, OperationDependency> dependencyTable;
  private RowMeta rowMeta;
  private LoggingToAccumAdapter logAdapter;

  @Before
  public void setUp() throws Exception {
    // setup operations
    onApply = null;
    sparkOperation = new SparkOperation() {
      private static final long serialVersionUID = 8476175459713867336L;
      private String operationUUID = null;

      @Override public String getId() {
        return OPERATION_ID;
      }

      @Override public String getUUID() {
        return operationUUID == null ? ( operationUUID = OPERATION_ID + "_" + UUID.randomUUID() ) : operationUUID;
      }

      @Override public Optional<Operation> getLogicalOperation() {
        return Optional.empty();
      }

      @Override public void apply( Subscriber subscriber ) {
        if ( onApply != null ) {
          onApply.accept( subscriber );
        }
      }
    };

    dependencyTable = HashBasedTable.create();
    logAdapter = new LoggingToAccumAdapter();

    rowMeta = new RowMeta();
    rowMeta.addValueMeta( new ValueMetaString( "uuid" ) );
  }

  private SparkOperation mockOperation( String id ) {
    SparkOperation sparkOperation = mock( SparkOperation.class );
    when( sparkOperation.getId() ).thenReturn( id );
    return sparkOperation;
  }

  private Observable<DriverTask> create() {
    taskObservable = TaskObservable
      .create( javaSparkContext, sparkOperation, dependencyTable, logAdapter, Collections.emptyMap(),
        new MetricsAccumulator( javaSparkContext, sparkOperation.getId() ) );
    return Observable.wrap( taskObservable );
  }

  public JavaRDD<Row> generate( long count ) {
    return Stream.generate( UUID::randomUUID ).limit( count )
      .map( uuid -> new KettleRow( rowMeta, new Object[] { uuid.toString() } ) )
      .collect( parallelize() );
  }

  public Dataset<Row> generateDataset( long count ) {
    return SparkSession.builder()
      .config( javaSparkContext.getConf() )
      .getOrCreate()
      .createDataset( generate( count ).rdd(), Encoders.javaSerialization( Row.class ) );
  }

  public OperationDependency addDependency( OperationDependency dependency ) {
    dependencyTable.put( dependency.getFrom(), dependency.getTo(), dependency );
    return dependency;
  }

  public OperationDependency addDependency( SparkOperation from, SparkOperation to ) {
    return addDependency( new OperationDependency( from, to, Hop.TYPE_NORMAL ) );
  }

  /**
   * Operation has no inputs or outputs, single action
   */
  @Test
  public void detachedAction() throws Exception {
    OperationDependency out = addDependency( this.sparkOperation, mockOperation( "OUT" ) );
    long size = 10L;
    onApply = subscriber -> subscriber.setDatasetOutput(
      CompletableFuture.completedFuture( size )
        .thenApplyAsync( this::generateDataset, subscriber::registerDriverAction )
    );

    Observable<DriverTask> observable = create();
    // Get first registered task
    DriverTask task = observable.firstOrError().timeout( 1, TimeUnit.SECONDS ).blockingGet();
    ImmutableList<Future<?>> futures = ImmutableList.of( task, out );

    // Assert waiting on work in driver
    assertThat( futures, everyItem( hasProperty( "done", is( false ) ) ) );

    task.run();
    //This is end operation so we have to generate the Final Operation Event
    FinalOperationEvent.sendEvent( javaSparkContext, sparkOperation.getUUID() );
    // Assert that output RDD has been resolved
    assertThat( futures, everyItem( hasProperty( "done", is( true ) ) ) );

    // Resolve RDD
    assertThat( out.get().count(), equalTo( size ) );

    // Assert that observable is done and this was the only task
    assertThat( observable.singleOrError().timeout( 1, TimeUnit.SECONDS ).blockingGet(), is( task ) );
  }

  /**
   * Operation has input and output RDDs, no driver actions
   */
  @Test
  public void processor() throws Exception {
    // Dummy Step - Combines all inputs, broadcast to all outputs
    onApply = this::forwardInputs;
    Stream.of( "IN_1", "IN_2", "IN_3" ).forEach( id -> {
      SparkOperation input = mockOperation( id );
      addDependency( input, sparkOperation );
    } );
    Stream.of( "OUT_1", "OUT_2", "OUT_3" ).forEach( id -> {
      SparkOperation output = mockOperation( id );
      addDependency( sparkOperation, output );
    } );

    Observable<DriverTask> observable = create();

    // Resolve all inputs
    dependencyTable.column( sparkOperation ).forEach( ( id, input ) -> {
      // Generate 20 random values, Set as input
      Dataset<Row> data = generateDataset( 20 );

      input.complete( data );
    } );

    Future<Long> taskCount = observable.count().toFuture();

    // Verify output
    Collection<OperationDependency> outputs = dependencyTable.row( sparkOperation ).values();
    assertThat( outputs, everyItem( hasProperty( "done", is( true ) ) ) );
    List<Long> resultCounts = outputs.stream()
      .map( CompletableFuture::join )
      .map( Dataset::count )
      .collect( Collectors.toList() );
    assertThat( resultCounts, everyItem( is( 60L ) ) );

    //This is end operation so we have to generate the Final Operation Event
    FinalOperationEvent.sendEvent( javaSparkContext, sparkOperation.getUUID() );
    // No work on driver
    assertThat( taskCount.get( 1, TimeUnit.SECONDS ), is( 0L ) );
  }

  @Test
  public void errorHandling() throws Exception {
    OperationDependency normal = new OperationDependency( sparkOperation, mockOperation( "NORMAL" ), Hop.TYPE_NORMAL );
    OperationDependency error = new OperationDependency( sparkOperation, mockOperation( "ERROR" ), Hop.TYPE_ERROR );
    ImmutableList<OperationDependency> outputs = ImmutableList.of( normal, error );
    outputs.forEach( this::addDependency );

    // Generate rows from step
    long count = 20L;
    onApply = subscriber -> {
      assertThat( subscriber.getExpectedOutputs(), contains( hasProperty( "id", is( "NORMAL" ) ) ) );
      assertThat( subscriber.getExpectedErrorOutputs(), contains( hasProperty( "id", is( "ERROR" ) ) ) );
      // Generate 20 random values, Set as input
      subscriber.setOutput( generate( count ) );
      subscriber.setErrorOutput( generate( count ) );
    };

    // Run
    Future<Long> taskCount = create().count().toFuture();
    //This is end operation so we have to generate the Final Operation Event
    FinalOperationEvent.sendEvent( javaSparkContext, sparkOperation.getUUID() );

    assertThat( outputs, everyItem( hasProperty( "done", is( true ) ) ) );
    assertThat( normal.join().count(), is( count ) );
    assertThat( error.join().count(), is( count ) );
    assertThat( taskCount.get( 1, TimeUnit.SECONDS ), is( 0L ) );
  }

  @Test
  public void errorDatasetHandling() throws Exception {
    OperationDependency normal = new OperationDependency( sparkOperation, mockOperation( "NORMAL" ), Hop.TYPE_NORMAL );
    OperationDependency error = new OperationDependency( sparkOperation, mockOperation( "ERROR" ), Hop.TYPE_ERROR );
    ImmutableList<OperationDependency> outputs = ImmutableList.of( normal, error );
    outputs.forEach( this::addDependency );

    // Generate rows from step
    long count = 20L;
    onApply = subscriber -> {
      assertThat( subscriber.getExpectedOutputs(), contains( hasProperty( "id", is( "NORMAL" ) ) ) );
      assertThat( subscriber.getExpectedErrorOutputs(), contains( hasProperty( "id", is( "ERROR" ) ) ) );
      // Generate 20 random values, Set as input
      subscriber.setDatasetOutput( generateDataset( count ) );
      subscriber.setErrorDatasetOutput( generateDataset( count ) );
    };

    // Run
    Future<Long> taskCount = create().count().toFuture();
    //This is end operation so we have to generate the Final Operation Event
    FinalOperationEvent.sendEvent( javaSparkContext, sparkOperation.getUUID() );

    assertThat( outputs, everyItem( hasProperty( "done", is( true ) ) ) );
    assertThat( normal.join().count(), is( count ) );
    assertThat( error.join().count(), is( count ) );
    assertThat( taskCount.get( 1, TimeUnit.SECONDS ), is( 0L ) );
  }

  @Test
  public void outputWithDefaultMetrics() throws Exception {
    // Generate 20 random values, Set as input
    long count = 20L;
    addDependency( mockOperation( "SOURCE" ), sparkOperation ).complete( generateDataset( count ) );
    onApply = subscriber -> {
      assertThat( subscriber.getExpectedOutputs(), empty() );
      JavaRDD<Row> data = subscriber.getInput().orElseThrow( AssertionError::new );
      subscriber.getMetricsAccumulator().setRowOut( count );
      subscriber.setOutput( data );
    };

    Observable<DriverTask> tasks = create();

    // Initial metrics should be empty
    Observable<Metrics> metrics = taskObservable.getMetrics();
    assertThat( metrics.blockingFirst(), equalTo( Metrics.empty() ) );
    Future<Metrics> finalMetrics = metrics.lastOrError().toFuture();

    // Run tasks (non-blocking)
    tasks.forEach( DriverTask::run );

    // Reported metrics should be updated
    assertThat( finalMetrics.get( 1, TimeUnit.SECONDS ).getOut(), is( count ) );

    // No Late-subscribers... event stream is closed now
  }

  @Test
  public void outputWithDefaultDatasetMetrics() throws Exception {
    // Generate 20 random values, Set as input
    long count = 20L;
    addDependency( mockOperation( "SOURCE" ), sparkOperation ).complete( generateDataset( count ) );
    onApply = subscriber -> {
      assertThat( subscriber.getExpectedOutputs(), empty() );
      Dataset<Row> data = subscriber.getDatasetInput().orElseThrow( AssertionError::new );
      subscriber.getMetricsAccumulator().setRowOut( count );
      subscriber.setDatasetOutput( data );
    };

    Observable<DriverTask> tasks = create();

    // Initial metrics should be empty
    Observable<Metrics> metrics = taskObservable.getMetrics();
    assertThat( metrics.blockingFirst(), equalTo( Metrics.empty() ) );
    Future<Metrics> finalMetrics = metrics.lastOrError().toFuture();

    // Run tasks (non-blocking)
    tasks.forEach( DriverTask::run );

    // Reported metrics should be updated
    assertThat( finalMetrics.get( 1, TimeUnit.SECONDS ).getOut(), is( count ) );

    // No Late-subscribers... event stream is closed now
  }

  // TODO Test recursive driver actions
}
