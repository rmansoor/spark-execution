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

import com.pentaho.di.engine.spark.api.SparkMapFunctionException;

import java.util.Iterator;

/**
 * Using this iterator will catch all {@link Exception}s and wrap it with a
 * {@link SparkMapFunctionException} that contains the Spark Operation UUID
 * so errors can be matched up with the Spark Operation that wired it up.
 *
 * @param <E> {@link Iterator}
 */
public abstract class FunctionIterator<E> implements Iterator<E> {
  private String operationUuid;

  public FunctionIterator( String operationUuid ) {
    this.operationUuid = operationUuid;
  }

  /**
   * {@link Iterator#next()}
   */
  protected abstract E nextObject() throws Exception;

  /**
   * Operates the same as {@link Iterator} but wraps all Exceptions with
   * {@link SparkMapFunctionException} so that an error can be matched up
   * with a Spark operation.
   *
   * @return {@link Iterator#next()}
   */
  @Override
  public E next() {
    try {
      return nextObject();
    } catch ( Exception e ) {
      throw new SparkMapFunctionException( operationUuid, "Spark function failed - " + operationUuid, e );
    }
  }
}
