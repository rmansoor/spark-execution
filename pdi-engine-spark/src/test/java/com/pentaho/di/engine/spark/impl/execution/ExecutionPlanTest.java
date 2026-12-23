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

import com.google.common.collect.ImmutableTable;
import com.google.common.collect.Maps;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.engine.api.model.Hop;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.model.Transformation;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;

import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasProperty;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Created by hudak on 3/6/17.
 */
@RunWith( MockitoJUnitRunner.class )
public class ExecutionPlanTest extends AbstractSparkTest {
  private Map<String, Consumer<Subscriber>> compiledOperations;
  private Transformation transformation;
  private HashMap<String, MetricsAccumulator> metricAccumulators;

  @Before
  public void setUp() throws Exception {
    transformation = new Transformation( UUID.randomUUID().toString() );
    compiledOperations = Maps.newHashMap();
    metricAccumulators = Maps.newHashMap();
  }

  /**
   * Build an execution plan from a model with one path
   */
  @Test
  public void buildLinearModel() throws Exception {
    Operation a = transformation.createOperation( "A" );
    Operation b = transformation.createOperation( "B" );
    Operation c = transformation.createOperation( "C" );
    transformation.createHop( a, b );
    transformation.createHop( b, c );

    MetricsAccumulator aAccumulator = mock( MetricsAccumulator.class );
    metricAccumulators.put( "A", aAccumulator );
    ExecutionPlan executionPlan = new ExecutionPlan.Builder( javaSparkContext )
      .add( transformation.getOperations(), this::compiler )
      .metricAccumulators( metricAccumulators )
      .build( javaSparkContext );

    verifyLogicalModel( executionPlan.getMaterializedOperations() );

    assertSame( aAccumulator, executionPlan.getMaterializedOperations().get( "A" ).metricsAccumulator );
  }

  @Test
  public void buildSplitModel() throws Exception {
    Operation a = transformation.createOperation( "A" );
    Operation b = transformation.createOperation( "B" );
    Operation c1 = transformation.createOperation( "C1" );
    Operation c2 = transformation.createOperation( "C2" );
    transformation.createHop( a, b );
    transformation.createHop( b, c1 );
    transformation.createHop( b, c2 );

    ExecutionPlan executionPlan = new ExecutionPlan.Builder( javaSparkContext )
      .add( transformation.getOperations(), this::compiler )
      .metricAccumulators( metricAccumulators )
      .build( javaSparkContext );

    verifyLogicalModel( executionPlan.getMaterializedOperations() );
  }


  private void verifyLogicalModel( Map<String, TaskObservable> materializedOperations ) {
    // Each operation has been added to the plan
    transformation.getOperations().forEach( op -> {
      assertThat( materializedOperations, hasKey( op.getId() ) );
    } );

    // Verify lineage
    transformation.getHops().forEach( hop -> {
      TaskObservable from = materializedOperations.get( hop.getFrom().getId() );
      TaskObservable to = materializedOperations.get( hop.getTo().getId() );

      assertThat( to + " sources", to.getSources(), hasItems( from.getSparkOperation() ) );
      assertThat( from + " targets", from.getTargets(), hasItems( to.getSparkOperation() ) );
    } );
  }

  @Test
  public void buildWithMissingOperation() throws Exception {
    Operation a = transformation.createOperation( "A" );
    Operation b = transformation.createOperation( "B" );
    transformation.createHop( a, b );

    assertThrows( IllegalStateException.class, () -> {
      new ExecutionPlan.Builder( javaSparkContext )
        .add( transformation.getOperations(), this::compiler )
        .addDependency( "B", "none such", Hop.TYPE_NORMAL )
        .build( javaSparkContext );
    } );
  }

  @Test
  public void dependencyTable() throws Exception {
    final SparkOperation A = when( mock( SparkOperation.class ).getId() ).thenReturn( "A" ).getMock();
    final SparkOperation B = when( mock( SparkOperation.class ).getId() ).thenReturn( "B" ).getMock();
    final SparkOperation E = when( mock( SparkOperation.class ).getId() ).thenReturn( "E" ).getMock();

    ExecutionPlan plan = new ExecutionPlan.Builder( javaSparkContext )
      .add( A ).add( B ).add( E )
      .addDependency( "A", "B", Hop.TYPE_NORMAL )
      .addDependency( "A", "E", Hop.TYPE_ERROR )
      .metricAccumulators( metricAccumulators )
      .build( javaSparkContext );

    ImmutableTable<SparkOperation, SparkOperation, OperationDependency> dependencyTable = plan.getDependencyTable();
    assertThat( dependencyTable.cellSet(), hasSize( 2 ) );
    assertThat( dependencyTable.get( A, B ), hasProperty( "type", is( Hop.TYPE_NORMAL ) ) );
    assertThat( dependencyTable.get( A, E ), hasProperty( "type", is( Hop.TYPE_ERROR ) ) );
  }

  private SparkOperation compiler( Operation operation ) {
    return new SparkOperation() {
      private static final long serialVersionUID = -2907021677479730519L;
      private String operationUUID = null;

      @Override public String getId() {
        return operation.getId();
      }

      @Override public String getUUID() {
        return operationUUID == null ? ( operationUUID = operation.getId() + "_" + UUID.randomUUID() ) : operationUUID;
      }

      @Override public void apply( Subscriber subscriber ) {
        Optional.ofNullable( compiledOperations.get( getId() ) ).ifPresent( onApply -> onApply.accept( subscriber ) );
      }

      @Override public Optional<Operation> getLogicalOperation() {
        return Optional.of( operation );
      }

      @Override public String toString() {
        return "Mock SparkOperation - " + getId();
      }
    };
  }
}
