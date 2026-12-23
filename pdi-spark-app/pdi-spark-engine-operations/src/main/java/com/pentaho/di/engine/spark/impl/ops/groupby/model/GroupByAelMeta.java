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

import java.util.List;
import java.util.stream.Collectors;

/**
 * Model class that holds all the information that the user has configured for the GroupBy step
 * <p>
 * This is a simplified version of the information from the existing org.pentaho.di.trans.steps.groupby.GroupByMeta
 * Refactored here Refactored here fo simplify AEL code.
 * <p>
 * DataMappers will be used to map from the GroupByMeta to this class.
 * <p>
 * Created by Joe Rice - 2/9/2018
 */
public class GroupByAelMeta {
  String stepName;
  Boolean shouldIncludeAllRows;
  Boolean shouldAddLineNumbersToEachRow;
  String lineNumbersFieldName;
  Boolean shouldAlwaysReturnResultRow;
  List<PentahoSparkField> groupingFields;
  List<GroupByAggregateField> aggregateFields;

  public String getStepName() {
    return stepName;
  }

  public void setStepName( String stepName ) {
    this.stepName = stepName;
  }

  public Boolean getShouldIncludeAllRows() {
    return shouldIncludeAllRows;
  }

  public void setShouldIncludeAllRows( Boolean shouldIncludeAllRows ) {
    this.shouldIncludeAllRows = shouldIncludeAllRows;
  }

  public Boolean getShouldAddLineNumbersToEachRow() {
    return shouldAddLineNumbersToEachRow;
  }

  public void setShouldAddLineNumbersToEachRow( Boolean shouldAddLineNumbersToEachRow ) {
    this.shouldAddLineNumbersToEachRow = shouldAddLineNumbersToEachRow;
  }

  public Boolean getShouldAlwaysReturnResultRow() {
    return shouldAlwaysReturnResultRow;
  }

  public void setShouldAlwaysReturnResultRow( Boolean shouldAlwaysReturnResultRow ) {
    this.shouldAlwaysReturnResultRow = shouldAlwaysReturnResultRow;
  }

  public List<PentahoSparkField> getGroupingFields() {
    return groupingFields;
  }

  public void setGroupingFields( List<PentahoSparkField> groupingFields ) {
    this.groupingFields = groupingFields;
  }

  public List<GroupByAggregateField> getAggregateFields() {
    return aggregateFields;
  }

  public void setAggregateFields(
    List<GroupByAggregateField> aggregateFields ) {
    this.aggregateFields = aggregateFields;
  }

  public String getLineNumbersFieldName() {
    return lineNumbersFieldName;
  }

  public void setLineNumbersFieldName( String lineNumbersFieldName ) {
    this.lineNumbersFieldName = lineNumbersFieldName;
  }

  public List<GroupByAggregateField> getDistinctCountAggregateFields() {
    return aggregateFields.stream()
      .filter(
        aggregateField -> aggregateField.getAggregateType()
          .equals( GroupByAggregationTypeEnum.TYPE_GROUP_COUNT_DISTINCT )
      ).collect( Collectors.toList() );
  }

  public List<GroupByAggregateField> getNonDistinctCountAggregateFields() {
    return aggregateFields.stream()
      .filter(
        aggregateField -> !aggregateField.getAggregateType()
          .equals( GroupByAggregationTypeEnum.TYPE_GROUP_COUNT_DISTINCT )
      ).collect( Collectors.toList() );
  }

  public boolean hasGroupingFields() {
    return ( getGroupingFields() != null && !getGroupingFields().isEmpty() );
  }

  public boolean containsGroupingFieldName( String fieldName ) {
    for ( PentahoSparkField groupingField : this.getGroupingFields() ) {
      if ( groupingField.getFieldName().equals( fieldName ) ) {
        return true;
      }
    }

    return false;
  }

  public boolean containsAggregateFieldName( String fieldName ) {
    for ( GroupByAggregateField aggregateField : this.getAggregateFields() ) {
      if ( aggregateField.getAggregateField().getFieldName().equals( fieldName ) ) {
        return true;
      }
    }

    return false;
  }
}
