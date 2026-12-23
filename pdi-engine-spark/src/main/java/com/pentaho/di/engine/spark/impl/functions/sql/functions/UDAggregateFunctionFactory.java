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

package com.pentaho.di.engine.spark.impl.functions.sql.functions;

import org.apache.spark.sql.expressions.UserDefinedAggregateFunction;

/**
 * Simple factory class that can create new instances of a given User Defined Aggregation Function.
 * <p>
 * User Defined Aggregate Functions (UDAFs) are custom functions that can be used inside Spark SQL and Hive to provide
 * custom aggregtion functionality.
 * <p>
 * Created by Joe Rice 2/9/2018
 */
public class UDAggregateFunctionFactory {

  private UDAggregateFunctionFactory() {
    // Private constructor prevents instantiation of utility classes
  }

  /**
   * Factory method to create a new UDAF from a class definition.
   * <p>
   * This method expects all classes to have a zero-argument exeption.
   *
   * @param clazz - the class type of the UDAF to create.
   * @return a new UDAF object of type clazz
   */
  public static UserDefinedAggregateFunction newInstance( Class clazz ) {
    try {
      return (UserDefinedAggregateFunction) clazz.newInstance();
    } catch ( Exception e ) {
      return null;
    }
  }
}
