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

import com.google.common.collect.ImmutableMap;
import com.pentaho.di.engine.spark.annotations.DatasetTunable;
import com.pentaho.di.engine.spark.annotations.SparkTuningSetting;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.execution.DriverTask;
import com.pentaho.di.engine.spark.impl.execution.OperationDependency;
import com.pentaho.di.engine.spark.util.OperationSubjects;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.util.AccumulatorV2;

import java.util.Map;
import java.util.Set;

/**
 * Factory for resolving which Subscriber to supply
 * {@link TunableOperationSubscriber} supports the application of
 * {@link SparkTuningSetting}
 * values using a SparkOperation's Subscriber
 */
public class OperationSubscriberFactory {
  private OperationSubscriberFactory() {
    throw new IllegalStateException( "Utility class" );
  }

  public static Subscriber create( Map<SparkOperation, Dataset<Row>> inputs,
                                   ImmutableMap<SparkOperation, OperationDependency> targets,
                                   Set<DriverTask> activeTasks,
                                   SparkOperation sparkOperation,
                                   Map<String, AccumulatorV2> accumulators,
                                   OperationSubjects subjects,
                                   MetricsAccumulator metricsAccumulator ) {

    if ( sparkOperation.getClass().isAnnotationPresent( DatasetTunable.class ) ) {
      return new TunableOperationSubscriber( inputs, targets, activeTasks, sparkOperation,
        accumulators, subjects, metricsAccumulator );
    }

    return new OperationSubscriber( inputs, targets, activeTasks, sparkOperation,
      accumulators, subjects, metricsAccumulator );
  }
}
