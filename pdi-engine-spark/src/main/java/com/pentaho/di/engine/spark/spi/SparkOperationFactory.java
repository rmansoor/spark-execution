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

package com.pentaho.di.engine.spark.spi;

import com.google.common.collect.ImmutableMap;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.SparkOperationResolver;
import org.apache.spark.api.java.JavaSparkContext;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.step.StepMeta;

import java.util.Arrays;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Factory class for SparkOperations and lambda functions.
 */
public class SparkOperationFactory {
  private final SparkOperationResolver constructor;
  private final ImmutableMap<String, Supplier<ConfigurableFunction>> functionSuppliers;
  private java.util.function.Predicate<org.pentaho.di.trans.step.StepMeta> supportedSteps = stepMeta -> true;

  /**
   * Create a new factory with registered configurable functions
   *
   * @param sparkOperationConstructor SparkOperation constructor
   * @param functionConstructors      constructors for ConfigurableFunctions
   */
  @SafeVarargs public SparkOperationFactory( SparkOperationResolver sparkOperationConstructor,
                                             Supplier<ConfigurableFunction>... functionConstructors ) {
    this( sparkOperationConstructor, Arrays.stream( functionConstructors ) );
  }

  public SparkOperationFactory( SparkOperationResolver sparkOperationConstructor,
                                Stream<Supplier<ConfigurableFunction>> functionConstructors ) {
    this.constructor = sparkOperationConstructor;
    this.functionSuppliers = ImmutableMap.copyOf( functionConstructors.collect( Collectors.toMap(
      supplier -> supplier.get().getClass().getName(),
      Function.identity()
    ) ) );
  }

  /**
   * Limits this factory to the steps it can run natively. A step it does not support (for example a step option
   * without a Spark equivalent) runs as a generic Kettle step instead.
   *
   * @param supportedSteps true for the steps this factory can run
   * @return this factory
   */
  public SparkOperationFactory supporting( java.util.function.Predicate<org.pentaho.di.trans.step.StepMeta> supportedSteps ) {
    this.supportedSteps = java.util.Objects.requireNonNull( supportedSteps );
    return this;
  }

  /** @return true if this factory can run the step natively; all steps unless {@link #supporting} was used */
  public boolean supports( org.pentaho.di.trans.step.StepMeta stepMeta ) {
    return supportedSteps.test( stepMeta );
  }

  /**
   * Creates an instance of a {@link SparkOperation}
   *
   * @param operation        The {@link Operation} within the given {@link Transformation}
   * @param transformation   The {@link Transformation} containing the full set of
   *                         {@link org.pentaho.di.trans.step.StepMeta} objects
   * @param stepMeta         The {@link StepMeta} which is being run within Spark
   * @param sparkContext     The {@link org.apache.spark.SparkContext}
   * @param executionContext The {@link ExecutionContext}
   * @return A {@link SparkOperation}
   */
  public SparkOperation getOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                      JavaSparkContext sparkContext, ExecutionContext executionContext )
    throws KettlePluginException {
    return constructor.resolve( operation, transformation, stepMeta, sparkContext, executionContext );
  }

  /**
   * Create a new registered ConfigurableFunction of the requested type
   *
   * @param className Class name of the function to be retrieved
   * @param <T>       input type
   * @param <R>       output type
   * @return a new instance
   */
  @SuppressWarnings( "unchecked" )
  public <T, R> ConfigurableFunction<T, R> getFunction( String className ) {
    return Optional.ofNullable( functionSuppliers.get( className ) )
      .map( Supplier::get )
      .orElseThrow( () -> new IllegalArgumentException( className + " is not a registered function" ) );
  }
}
