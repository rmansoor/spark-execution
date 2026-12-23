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

import org.apache.spark.api.java.JavaSparkContext;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.step.StepMeta;

@FunctionalInterface
public interface SparkOperationResolver {

  /**
   * Resolves a {@link SparkOperation} provided the given input.
   *
   * @param operation        The {@link Operation} to execute
   * @param transformation   The {@link Transformation} containing the {@link StepMeta}
   * @param stepMeta         The {@link StepMeta} which will be executed
   * @param sparkContext     The {@link JavaSparkContext}
   * @param executionContext The {@link ExecutionContext}
   * @return A {@link SparkOperation}
   * @throws KettlePluginException
   */
  SparkOperation resolve( Operation operation, Transformation transformation, StepMeta stepMeta,
                          JavaSparkContext sparkContext, ExecutionContext executionContext )
    throws KettlePluginException;
}
