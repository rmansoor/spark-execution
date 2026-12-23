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

package com.pentaho.di.engine.spark.util;

import org.apache.commons.lang3.StringUtils;

import java.util.LinkedList;
import java.util.List;

/**
 * Created by fcamara on 6/11/2017.
 */
public class LogTableBuilder {
  List<String[]> rows = new LinkedList<>();

  public void addRow( String... cols ) {
    rows.add( cols );
  }

  private int[] colWidths() {
    int cols = -1;

    for ( String[] row : rows ) {
      cols = Math.max( cols, row.length );
    }

    int[] widths = new int[ cols ];

    for ( String[] row : rows ) {
      for ( int colNum = 0; colNum < row.length; colNum++ ) {
        widths[ colNum ] =
          Math.max(
            widths[ colNum ],
            StringUtils.length( row[ colNum ] ) );
      }
    }
    return widths;
  }

  @Override
  public String toString() {
    StringBuilder buf = new StringBuilder();

    int[] colWidths = colWidths();

    buf.append( '\n' );
    for ( String[] row : rows ) {
      for ( int colNum = 0; colNum < row.length; colNum++ ) {
        buf.append(
          StringUtils.rightPad(
            StringUtils.defaultString(
              row[ colNum ] ), colWidths[ colNum ] ) );
        buf.append( ' ' );
      }
      buf.append( '\n' );
    }
    return buf.toString();
  }

}
