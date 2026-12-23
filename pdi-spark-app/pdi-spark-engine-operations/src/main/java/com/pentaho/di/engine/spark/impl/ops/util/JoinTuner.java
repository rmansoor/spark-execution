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

package com.pentaho.di.engine.spark.impl.ops.util;

import org.apache.spark.sql.Dataset;
import org.pentaho.di.core.util.Utils;

import static org.apache.spark.sql.functions.broadcast;

/**
 * Interface and default methods for implementing join tuning ability on Dataset spark object.
 * <p>
 * SparkOperations implementing this interface should override implementations of getters corresponding to Join Tuning
 * parameters they support (currently only getJoinBroadcastStepName()), then perform a call to applyJoinTuning() on
 * each Dataset to be used on join operation, before the SparkAPI call to join().
 * <p>
 * For setting the parameters, the implementing SparkOperation can use the @JoinTunable annotation and mark
 * corresponding fields with @SparkTuningSetting annotation. This will allow SparkTuningInjector class (called from
 * PluginRegistryResolver.resolve() ) set these params based on values coming from the transformation/.ktr file.
 */
public interface JoinTuner {

  enum LogMessage {
    JOIN_BROADCASTSTEPNAME_PARAM_SET( "JoinTuner.BroadcastStepName.ParamSet" );

    private String message;

    LogMessage( String str ) {
      this.message = str;
    }

    @Override
    public String toString() {
      return this.message;
    }
  }

  /**
   * Returns the value for tuning parameter join.broadcast.stepName, if present/supported
   */
  default String getJoinBroadcastStepName() {
    return null;
  }


  /**
   * Logs a message using implementing class logging mechanism.
   * Default implementation is empty, classes interested in having tuning messages should implement with something like
   * Util.getOperationLogger(subscriber).basic( BaseMessages.getString(this.class, message, params) )
   *
   * @param message
   */
  default void logTuningMessage( String message, Object... params ) {
  }

  /**
   * Applies all supported tuning parameters to a Dataset object to be used in a spark join transform.
   *
   * @param dataset input Dataset object to which join tuning parameters must be applied
   * @return Dataset object with tuning params applied
   */
  default Dataset applyJoinTuning( String stepName, Dataset dataset ) {
    Dataset resultDataset = dataset;

    // join.broadcast.stepName - check if tuning param is present and apply it to our Dataset object
    String broadcastStepName = getJoinBroadcastStepName();
    if ( broadcastStepName != null && !Utils.isEmpty( broadcastStepName.trim() )
      && broadcastStepName.trim().equals( stepName ) ) {
      resultDataset = broadcast( dataset );
      logTuningMessage( LogMessage.JOIN_BROADCASTSTEPNAME_PARAM_SET.toString(), stepName );
    }
    // additional (future) join tuning parameters can be added here

    return resultDataset;

  }
}
