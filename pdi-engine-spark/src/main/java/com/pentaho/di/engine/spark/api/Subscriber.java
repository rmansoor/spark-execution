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

package com.pentaho.di.engine.spark.api;

import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.logger.OperationLogger;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.util.AccumulatorV2;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.api.reporting.Metrics;
import org.pentaho.di.engine.api.reporting.Status;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.UnaryOperator;

/**
 * Functional interface passed from the engine into each operation when wiring.
 * <p>
 * RDD interfaces are being deprecated and replaced with Dataset interfaces
 * This interface will support both until all operations are converted to Datasets
 */
public interface Subscriber {

  /**
   * Set of operations expecting RDDs from this operation, from logical model
   * <p>
   * Special note: if this operation has no next steps, expected output is set to a special terminal operation. This
   * terminal RDD is used to compute what the output would be if there were following steps and may be used by the
   * engine for collecting metrics and previewing rows.
   *
   * @return Set of operations expecting RDDs from this operation
   */
  Set<SparkOperation> getExpectedOutputs();

  /**
   * Set of operations expecting error stream RDDs from this operation, from logical model
   *
   * @return Set of operations expecting error stream RDDs from this operation
   */
  Set<SparkOperation> getExpectedErrorOutputs();

  /**
   * Input RDDs for this operation. If this is a source, this map will be empty
   * This is being deprecated for Dataset use in all operations
   *
   * @return Map of input operations to RDDs
   */
  @Deprecated
  Map<SparkOperation, JavaRDD<Row>> getInputs();

  /**
   * Input Datasets for this operation. If this is a source, the map will be empty
   *
   * @return Map of input operations to RDDs
   */
  Map<SparkOperation, Dataset<Row>> getDatasetInputs();

  /**
   * Get combined input from all previous operations, or empty if none.
   * This is being deprecated for Dataset use in all operations
   *
   * @return Map of input operations to completable future RDDs
   */
  @Deprecated
  default Optional<JavaRDD<Row>> getInput() {
    return getInputs().values().stream().reduce( JavaRDD::union );
  }

  /**
   * Get combined input from all previous operations, or empty if none.
   *
   * @return Map of input operations to Datasets
   */
  default Optional<Dataset<Row>> getDatasetInput() {
    return getDatasetInputs().values().stream().reduce( Dataset::union );
  }

  /**
   * Add results to this operation. May be called multiple times if handling more than one type of output. By the end
   * of {@link SparkOperation#apply(Subscriber)}, all expected outputs should have a result set.
   * This is being deprecated for Dataset use in all operations
   * <p>
   *
   * @param output      Destination for the output
   * @param futureValue Future value
   */
  @Deprecated
  void addOutput( SparkOperation output, CompletableFuture<JavaRDD<Row>> futureValue );

  /**
   * Add results to this operation. May be called multiple times if handling more than one type of output. By the end
   * of {@link SparkOperation#apply(Subscriber)}, all expected outputs should have a result set.
   * <p>
   *
   * @param output      Destination for the output
   * @param futureValue Future value
   */
  void addDatasetOutput( SparkOperation output, CompletableFuture<Dataset<Row>> futureValue );

  /**
   * Add results to this operation. May be called multiple times if handling more than one type of output. By the end
   * of {@link SparkOperation#apply(Subscriber)}, all expected outputs should have a result set.
   * This is being deprecated for Dataset use in all operations
   * <p>
   *
   * @param output Destination for the output
   * @param value  Value
   */
  @Deprecated
  default void addOutput( SparkOperation output, JavaRDD<Row> value ) {
    addOutput( output, CompletableFuture.completedFuture( value ) );
  }

  /**
   * Add results to this operation. May be called multiple times if handling more than one type of output. By the end
   * of {@link SparkOperation#apply(Subscriber)}, all expected outputs should have a result set.
   * <p>
   *
   * @param output Destination for the output
   * @param value  Value
   */
  default void addDatasetOutput( SparkOperation output, Dataset<Row> value ) {
    addDatasetOutput( output, CompletableFuture.completedFuture( value ) );
  }

  /**
   * Add error stream results to this operation. May be called multiple times if handling more than one type of
   * output. By the end of {@link SparkOperation#apply(Subscriber)}, all expected outputs should have a result set.
   * This is being deprecated for Dataset use in all operations
   * <p>
   *
   * @param output      Destination for the error output
   * @param futureValue Future value
   */
  @Deprecated
  void addErrorOutput( SparkOperation output, CompletableFuture<JavaRDD<Row>> futureValue );

  /**
   * Add error stream results to this operation. May be called multiple times if handling more than one type of
   * output. By the end of {@link SparkOperation#apply(Subscriber)}, all expected outputs should have a result set.
   * This is being deprecated for Dataset use in all operations
   * <p>
   *
   * @param output Destination for the output
   * @param value  Value
   */
  @Deprecated
  default void addErrorOutput( SparkOperation output, JavaRDD<Row> value ) {
    addErrorOutput( output, CompletableFuture.completedFuture( value ) );
  }

  /**
   * Add error stream results to this operation. May be called multiple times if handling more than one type of
   * output. By the end of {@link SparkOperation#apply(Subscriber)}, all expected outputs should have a result set.
   * <p>
   *
   * @param output      Destination for the error output
   * @param futureValue Future value
   */
  void addErrorDatasetOutput( SparkOperation output, CompletableFuture<Dataset<Row>> futureValue );

  /**
   * Add error stream results to this operation. May be called multiple times if handling more than one type of
   * output. By the end of {@link SparkOperation#apply(Subscriber)}, all expected outputs should have a result set.
   * <p>
   *
   * @param output Destination for the output
   * @param value  Value
   */
  default void addErrorDatasetOutput( SparkOperation output, Dataset<Row> value ) {
    addErrorDatasetOutput( output, CompletableFuture.completedFuture( value ) );
  }

  /**
   * Set results for this operation. Should be called only once, and in place {@code addOutput}.
   * This is being deprecated for Dataset use in all operations
   * <p>
   *
   * @param output output RDD value
   */
  @Deprecated
  default void setOutput( JavaRDD<Row> output ) {
    setOutput( CompletableFuture.completedFuture( output ) );
  }

  /**
   * Set results for this operation. Should be called only once, and in place {@code addOutput}.
   * This is being deprecated for Dataset use in all operations
   * <p>
   *
   * @param output future RDD value
   */
  @Deprecated
  void setOutput( CompletableFuture<JavaRDD<Row>> output );

  /**
   * Set results for this operation. Should be called only once, and in place {@code addOutput}.
   * <p>
   *
   * @param output output RDD value
   */
  default void setDatasetOutput( Dataset<Row> output ) {
    setDatasetOutput( CompletableFuture.completedFuture( output ) );
  }

  /**
   * Set results for this operation. Should be called only once, and in place {@code addOutput}.
   * <p>
   *
   * @param output future RDD value
   */
  void setDatasetOutput( CompletableFuture<Dataset<Row>> output );

  /**
   * Set error stream results for this operation. Should be called only once, and in place {@code addOutput}.
   * This is being deprecated for Dataset use in all operations
   * <p>
   *
   * @param output output RDD value
   */
  @Deprecated
  default void setErrorOutput( JavaRDD<Row> output ) {
    setErrorOutput( CompletableFuture.completedFuture( output ) );
  }

  /**
   * Set error stream results for this operation. Should be called only once, and in place {@code addOutput}.
   * This is being deprecated for Dataset use in all operations
   * <p>
   *
   * @param output future RDD value
   */
  @Deprecated
  void setErrorOutput( CompletableFuture<JavaRDD<Row>> output );

  /**
   * Set error stream results for this operation. Should be called only once, and in place {@code addOutput}.
   * <p>
   *
   * @param output output RDD value
   */
  default void setErrorDatasetOutput( Dataset<Row> output ) {
    setErrorDatasetOutput( CompletableFuture.completedFuture( output ) );
  }

  /**
   * Set error stream results for this operation. Should be called only once, and in place {@code addOutput}.
   * <p>
   *
   * @param output future RDD value
   */
  void setErrorDatasetOutput( CompletableFuture<Dataset<Row>> output );

  /**
   * Register a blocking action to run on the spark driver once materialization is complete. Use this to complete any
   * new futures
   *
   * @param action Runnable action to execute on the spark driver
   */
  void registerDriverAction( Runnable action );

  /**
   * Update reported metrics for this operation. This must be done before {@link SparkOperation#apply(Subscriber)}
   * completes, or
   * within a driver action.
   *
   * @param update operator to adjust metrics
   */
  void updateMetrics( UnaryOperator<Metrics> update );

  Map<String, AccumulatorV2> getAccumulators();

  OperationLogger getLogger();

  /**
   * Gathers metrics for this operation
   *
   * @return Metrics for Rows In, Rows Out, Rows Error and Rows In flight
   */
  MetricsAccumulator getMetricsAccumulator();

  /**
   * Update status information for this operation. This must be done before {@link SparkOperation#apply(Subscriber)}
   * completes, or
   * within a driver action.
   *
   * @param status   Status of the step
   * @param msgError Error message in case of failure
   */
  void updateStatus( Status status, String msgError );


  /**
   * Finalize this operation.
   *
   * @param throwable Throwable error message in case of failure
   */
  void finalize( Throwable throwable );


  /**
   * Initialize new Contexts that have been created within Spark
   *
   * @param context        New context that needs to be initialized
   * @param transformation Transformation associated with newly created context
   */
  void initializeContext( ExecutionContext context, Transformation transformation );

  void verifyTargetsSet();

  /**
   * Used to prepare the dataset.
   *
   * @param dataset dataset to prepare
   * @return prepared dataset
   */
  default Dataset<Row> prepareDataset( Dataset<Row> dataset ) {
    return dataset;
  }
}
