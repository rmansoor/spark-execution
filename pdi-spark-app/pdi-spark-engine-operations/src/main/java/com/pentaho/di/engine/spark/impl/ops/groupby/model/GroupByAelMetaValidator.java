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
import com.pentaho.di.engine.spark.api.SparkEngineException;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.steps.groupby.GroupByMeta;

import java.util.ArrayList;
import java.util.List;

/**
 * A simple validator for the Group By Spark Native Operation
 * <p>
 * Created by Joe Rice - 2/9/2018
 */
public class GroupByAelMetaValidator {
  private static final Class<?> PKG = GroupByAelMetaValidator.class;

  private static final String VALIDATION_MESSAGE_LINE_NUMBERS_CHECK =
    "GroupByAelMetaValidator.LineNumbersValidtionMessage";
  private static final String VALIDATION_MESSAGE_MISSING_AGGREGATE_FIELDS =
    "GroupByAelMetaValidator.MissingAggregateFieldsValidationMessage";
  private static final String VALIDATION_MESSAGE_AGGREGATE_VALUE_NOT_SET =
    "GroupByAelMetaValidator.AggregateFieldValueNotSetValidationMessage";
  private static final String VALIDATION_MESSAGE_CUM_AGGREGATE_BUT_NOT_ALL_ROWS =
    "GroupByAelMetaValidator.CumulatieAggregateButNotAllRowsValidationMessage";
  private static final String VALIDATION_MESSAGE_INVALID_FIELD_NAME =
    "GroupByAelMetaValidator.InvalidFieldNameValidationMessage";
  private static final String FIELD_NAME_VALIDATION_REGEX = "^[a-zA-Z_][a-zA-Z0-9_]*$";

  GroupByAelMeta groupByAelMetad;
  GroupByMeta groupByMeta;
  List<String> validationErrors = new ArrayList<>();

  private GroupByAelMetaValidator( GroupByAelMeta groupByAelMetad ) {
    this.groupByAelMetad = groupByAelMetad;
    this.groupByMeta = groupByMeta;
  }

  /**
   * Factory method to return a new instance of GroupByAelMetaValidator class.
   *
   * @param groupByAelMetad - the metadata to validate.
   * @return a new instance of this class.
   */
  public static GroupByAelMetaValidator init( GroupByAelMeta groupByAelMetad ) {
    return new GroupByAelMetaValidator( groupByAelMetad );
  }

  /**
   * Runs simple validation on the GroupByAelMeta model object.
   * <p>
   * Returns successfully if there are no validation erros.
   * <p>
   * Throws Exception if there are validation errors
   */
  public void validate() {
    this.validateBasicStepLevelInfo();
    this.validateGroupingFields();
    this.validateAggregateFields();

    if ( this.hasValidationErrors() ) {
      throw new SparkEngineException( this.buildExceptionMessage() );
    }
  }

  private void validateBasicStepLevelInfo() {
    if ( groupByAelMetad.getShouldAddLineNumbersToEachRow()
      && ( groupByAelMetad.getLineNumbersFieldName() == null
      || groupByAelMetad.getLineNumbersFieldName().trim().isEmpty() ) ) {
      validationErrors.add( BaseMessages.getString( PKG, VALIDATION_MESSAGE_LINE_NUMBERS_CHECK ) );
    }

    if ( groupByAelMetad.getAggregateFields() == null || groupByAelMetad.getAggregateFields().isEmpty() ) {
      validationErrors.add( BaseMessages.getString( PKG, VALIDATION_MESSAGE_MISSING_AGGREGATE_FIELDS ) );
    }
  }

  private void validateGroupingFields() {
    List<PentahoSparkField> groupingFields = groupByAelMetad.getGroupingFields();

    groupingFields.forEach( groupingField -> {
      this.validateGroupingField( groupingField );
    } );
  }

  private void validateGroupingField( PentahoSparkField groupingField ) {
    this.validateFieldName( groupingField.getFieldName(), "group" );
  }

  private void validateAggregateFields() {
    List<GroupByAggregateField> aggregateFields = groupByAelMetad.getAggregateFields();

    aggregateFields.forEach( aggregateField -> {
      this.validateAggregateField( aggregateField );
    } );
  }

  private void validateAggregateField( GroupByAggregateField aggregateField ) {
    GroupByAggregationTypeEnum aggregateType = aggregateField.getAggregateType();
    String aggregateFieldName = aggregateField.getAggregateField().getFieldName();
    String subjectFieldName =
      aggregateField.getSubjectField() != null ? aggregateField.getSubjectField().getFieldName() : null;

    this.validateFieldName( aggregateFieldName, "aggregate" );

    if ( subjectFieldName != null ) {
      this.validateFieldName( subjectFieldName, "aggregate subject" );
    }

    if ( aggregateType.isAggregateConfigValueRequired()
      && ( aggregateField.getAggregateFieldConfgValue() == null
      || aggregateField.getAggregateFieldConfgValue().trim().isEmpty() ) ) {
      validationErrors.add( BaseMessages
        .getString( PKG, VALIDATION_MESSAGE_AGGREGATE_VALUE_NOT_SET, aggregateFieldName, aggregateType.getCode() ) );
    }

    if ( aggregateType.isSqlAggFunctionCumulative() && !groupByAelMetad.getShouldIncludeAllRows() ) {
      validationErrors.add( BaseMessages
        .getString( PKG, VALIDATION_MESSAGE_CUM_AGGREGATE_BUT_NOT_ALL_ROWS, aggregateFieldName,
          aggregateType.getCode() ) );
    }

  }

  private void validateFieldName( String fieldName, String fieldType ) {
    if ( !fieldName.matches( FIELD_NAME_VALIDATION_REGEX ) ) {
      validationErrors.add( BaseMessages
        .getString( PKG, VALIDATION_MESSAGE_INVALID_FIELD_NAME, fieldType, fieldName, FIELD_NAME_VALIDATION_REGEX ) );
    }
  }

  private boolean hasValidationErrors() {
    return !validationErrors.isEmpty();
  }

  private String buildExceptionMessage() {
    StringBuilder sb = new StringBuilder();

    sb.
      append( "\n  Group By Validation Errors:\n" );

    for ( int i = 0; i < validationErrors.size(); i++ ) {
      String error = validationErrors.get( i );
      sb.append( "    Validation Error " )
        .append( ++i )
        .append( ":  " )
        .append( error )
        .append( "\n" );
    }

    return sb.toString();
  }

}
