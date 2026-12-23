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

package com.pentaho.di.engine.spark.impl.ops.groupby.model;

import com.pentaho.di.engine.spark.api.PentahoSparkField;

/**
 * Model class that holds information about each Group By Aggregate Field.
 * <p>
 * Aggregate Fields are the fields that aggregate calculations will be perfromed on.  i.e. sum, average, median, etc.
 * <p>
 * Created by Joe Rice - 2/8/2018
 */
public class GroupByAggregateField {
  private PentahoSparkField aggregateField;
  private PentahoSparkField subjectField;
  private GroupByAggregationTypeEnum aggregateType;
  private String aggregateFieldConfgValue;

  public PentahoSparkField getAggregateField() {
    return aggregateField;
  }

  public void setAggregateField( PentahoSparkField aggregateField ) {
    this.aggregateField = aggregateField;
  }

  public PentahoSparkField getSubjectField() {
    return subjectField;
  }

  public void setSubjectField( PentahoSparkField subjectField ) {
    this.subjectField = subjectField;
  }

  public GroupByAggregationTypeEnum getAggregateType() {
    return aggregateType;
  }

  public void setAggregateType( GroupByAggregationTypeEnum aggregateType ) {
    this.aggregateType = aggregateType;
  }

  public String getAggregateFieldConfgValue() {
    return aggregateFieldConfgValue;
  }

  public void setAggregateFieldConfgValue( String aggregateFieldConfgValue ) {
    this.aggregateFieldConfgValue = aggregateFieldConfgValue;
  }

  @Override public boolean equals( Object o ) {
    if ( this == o ) {
      return true;
    }
    if ( o == null || getClass() != o.getClass() ) {
      return false;
    }

    GroupByAggregateField that = (GroupByAggregateField) o;

    return aggregateField.equals( that.aggregateField );
  }

}
