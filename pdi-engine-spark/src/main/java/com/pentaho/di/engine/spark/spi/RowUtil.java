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

import org.apache.spark.sql.Row;

import java.util.Arrays;
import java.util.List;

/**
 * Utility class to help convert Spark Row into other constructs
 */
public class RowUtil {

  private RowUtil() {
    // Private constructor prevents instantiation of utility classes
  }

  /**
   * Returns an array of objects based on the Row object.
   *
   * @param row
   * @return Object[]
   */
  public static Object[] getObjects( Row row ) {
    Object[] result = new Object[ row.size() ];
    for ( int i = 0; i < row.size(); i++ ) {
      result[ i ] = row.get( i );
    }
    return result;
  }

  /**
   * Returns an array of field names based on the Row object.
   *
   * @param row
   * @return
   */
  public static List<String> getColumnNames( Row row ) {
    return Arrays.asList( row.schema().fieldNames() );
  }

}
