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

package com.pentaho.di.engine.spark.impl.execution;

import com.pentaho.di.engine.spark.api.SparkOperation;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

import java.util.concurrent.CompletableFuture;

import static com.google.common.base.MoreObjects.toStringHelper;
import static java.util.Objects.requireNonNull;

/**
 * Created by hudak on 4/19/17.
 */
public class OperationDependency extends CompletableFuture<Dataset<Row>> {

  private static final String FROM_CONST = "from";
  private static final String TO_CONST = "to";

  private final String type;
  private final SparkOperation from;
  private final SparkOperation to;

  public OperationDependency( SparkOperation from, SparkOperation to, String type ) {
    this.from = requireNonNull( from );
    this.to = requireNonNull( to );
    this.type = type;
  }

  public String getType() {
    return type;
  }

  public SparkOperation getFrom() {
    return from;
  }

  public SparkOperation getTo() {
    return to;
  }

  @Override public String toString() {
    return toStringHelper( this ).add( FROM_CONST, from ).add( TO_CONST, to ).toString();
  }
}
