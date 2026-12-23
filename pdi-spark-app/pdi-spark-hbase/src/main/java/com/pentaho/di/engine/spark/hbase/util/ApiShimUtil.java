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

package com.pentaho.di.engine.spark.hbase.util;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.client.HBaseAdmin;
import org.apache.hadoop.hbase.client.Scan;
import org.pentaho.big.data.kettle.plugins.hbase.HBaseConnectionException;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

/**
 * Helper class that handles HBase API differences between
 * vendors and versions
 * <p>
 * Handles:
 * Scan caching - certain vendors do not support `setCaching` method
 * Checking availability - HBase 2.x changed API contract
 */
public class ApiShimUtil {
  private static final String HBASE_AVAILABLE_V1_METHOD = "checkHBaseAvailable";
  private static final String HBASE_AVAILABLE_V2_METHOD = "available";

  private ApiShimUtil() {
    // Private constructor prevents instantiation of utility classes
  }

  /**
   * Wraps HBase availability check to support all versions
   *
   * @param conf
   * @throws HBaseConnectionException
   * @throws InvocationTargetException
   * @throws IllegalAccessException
   */
  public static void isAvailable( Configuration conf )
    throws HBaseConnectionException, InvocationTargetException, IllegalAccessException {
    Method checkHBaseAvailable;

    try {
      checkHBaseAvailable = HBaseAdmin.class.getDeclaredMethod( HBASE_AVAILABLE_V1_METHOD, Configuration.class );
    } catch ( NoSuchMethodException ex ) {
      try {
        checkHBaseAvailable = HBaseAdmin.class.getDeclaredMethod( HBASE_AVAILABLE_V2_METHOD, Configuration.class );
      } catch ( NoSuchMethodException ex2 ) {
        throw new HBaseConnectionException( "Cannot check connection through known API", ex2 );
      }
    }

    checkHBaseAvailable.invoke( HBaseAdmin.class, conf );
  }

  public static boolean setCachingSupported() {
    try {
      Scan.class.getDeclaredMethod( "setCaching", int.class );
      return true;
    } catch ( NoSuchMethodException ex ) {
      return false;
    }
  }
}
