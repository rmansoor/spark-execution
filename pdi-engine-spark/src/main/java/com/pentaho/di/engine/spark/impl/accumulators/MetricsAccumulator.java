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

package com.pentaho.di.engine.spark.impl.accumulators;

import com.google.common.annotations.VisibleForTesting;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.util.LongAccumulator;

import java.io.Serializable;

/**
 * Created by fcamara on 6/6/2017.
 */
public class MetricsAccumulator implements Serializable {
  private static final long serialVersionUID = -7490938085270064651L;
  private static final MetricsAccumulator EMPTY = new MetricsAccumulator();

  private LongAccumulator rowIn;
  private LongAccumulator rowOut;
  private LongAccumulator rowError;
  private LongAccumulator rowInflight;
  private String operationID;
  private boolean countRowIn = true;

  private MetricsAccumulator() {
    this.operationID = null;
    //accumulators init and register
    rowIn = null;
    rowOut = null;
    rowError = null;
    rowInflight = null;
  }

  public MetricsAccumulator( JavaSparkContext javaSparkContext, String operationID ) {
    this.operationID = operationID;
    //accumulators init and register
    rowIn = javaSparkContext.sc().longAccumulator();
    rowOut = javaSparkContext.sc().longAccumulator();
    rowError = javaSparkContext.sc().longAccumulator();
    rowInflight = javaSparkContext.sc().longAccumulator();
  }

  public static MetricsAccumulator empty() {
    return EMPTY;
  }

  public boolean isEmpty() {
    return rowIn == null;
  }

  public String getOperationID() {
    return operationID;
  }

  public void addRowIn() {
    if ( countRowIn && !isEmpty() ) {
      rowIn.add( 1 );
    }
  }

  public void addRowOut() {
    if ( !isEmpty() ) {
      rowOut.add( 1 );
    }
  }

  public void addRowError() {
    if ( !isEmpty() ) {
      rowError.add( 1 );
    }
  }

  public void addRowInFlight() {
    if ( !isEmpty() ) {
      rowInflight.add( 1 );
    }
  }

  public long getRowIn() {
    return rowIn == null ? -1 : rowIn.value();
  }

  public long getRowOut() {
    return rowOut == null ? -1 : rowOut.value();
  }

  @VisibleForTesting
  public void setRowOut( long nRows ) {
    if ( !isEmpty() ) {
      rowOut.setValue( nRows );
    }
  }

  public long getRowError() {
    return rowError == null ? -1 : rowError.value();
  }

  public long getRowInFlight() {
    return rowInflight == null ? -1 : rowInflight.value();
  }

  public void setCountRowIn( boolean value ) {
    if ( !isEmpty() ) {
      this.countRowIn = value;
    }
  }

  public boolean countRowIn() {
    return countRowIn;
  }
}
