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

import org.pentaho.di.engine.api.model.ModelElement;
import org.pentaho.di.engine.api.model.Operation;

import java.util.Optional;

public interface SparkOperation extends ModelElement {

  @Override String getId();

  /**
   * Return the unique identifier of this spark operation
   *
   * @return spark operation UUID
   */
  String getUUID();

  /**
   * Applies the given operation to execution plan
   * <p>
   * If this Op is associated with a flat map function, for example, the apply() should construct a new Rdd by attaching
   * the function to sources and setting outputs
   */
  void apply( Subscriber subscriber );

  /**
   * Most spark operations are created from {@link Operation}s. This method allows implementations to get back to the
   * logical model. Note that just because an operation reports it's logical model doesn't mean the SparkOperation was
   * generated 'from' that model. Several steps may return the same logical model and may have been injected by the
   * engine. It is safe, however, to assume that any associated RDDs represent data to or from the operation.
   * <p>
   * If absent, the operation was probably added by the engine to observe execution. If attempting to access within the
   * {@link SparkOperation#apply(Subscriber)} method and returns empty, assume operation is "MAIN" or default
   * input/output
   *
   * @return Original logical operation, if possible
   */
  default Optional<Operation> getLogicalOperation() {
    return Optional.empty();
  }
}
