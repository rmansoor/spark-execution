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

package com.pentaho.di.engine.spark.impl.ops.uniquerows.model;

import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.api.SparkOperation;
import org.pentaho.di.i18n.BaseMessages;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * A simple validator for the Group By Spark Native Operation
 * <p>
 * Created by Joe Rice - 2/22/2018
 */
public class UniqueRowsAelMetaValidator {
  private static final Class<?> PKG = UniqueRowsAelMetaValidator.class;

  private static final String VALIDATION_MESSAGE_COUNTER_ROW_CHECK =
    "UniqueRowsAelMetaValidator.CounterRowValidtionMessage";

  private static final String VALIDATION_MESSAGE_REDIRECT_DUP_ROW_CHECK =
    "UniqueRowsAelMetaValidator.RedireceDuplicateRowValidtionMessage";

  private static final String VALIDATION_MESSAGE_INVALID_HOPS_AT_LEAST_ONE_NORMAL =
    "UniqueRowsAelMetaValidator.InvalidHopsDefinedAtLeastOneNormalHop";

  private static final String VALIDATION_MESSAGE_INVALID_HOPS_MORE_THANK_1_ERROR =
    "UniqueRowsAelMetaValidator.InvalidHopsDefinedMoreThankOneErrorHop";

  private static final String VALIDATION_MESSAGE_INVALID_HOPS_NO_REDIRECT_BUT_ERROR_HOP =
    "UniqueRowsAelMetaValidator.InvalidHopsDefinedNoRedirectButErrorHopFound";

  private static final String VALIDATION_MESSAGE_INVALID_HOPS_REDIRECT_BUT_NO_ERROR_HOP =
    "UniqueRowsAelMetaValidator.InvalidHopsDefinedRedirectButNoErrorHopFound";

  UniqueRowsAelMeta uniqueRowsAelMeta;
  Set<SparkOperation> expectedOutputs;
  Set<SparkOperation> expectedErrorOutputs;

  List<String> validationErrors = new ArrayList<>();

  private UniqueRowsAelMetaValidator( UniqueRowsAelMeta uniqueRowsAelMeta,
                                      Set<SparkOperation> expectedOutputs,
                                      Set<SparkOperation> expectedErrorOutputs ) {
    this.uniqueRowsAelMeta = uniqueRowsAelMeta;
    this.expectedOutputs = expectedOutputs;
    this.expectedErrorOutputs = expectedErrorOutputs;
  }

  /**
   * Factory method to return a new instance of UniqueRowsAelMetaValidator class.
   *
   * @param uniqueRowsAelMeta - the metadata to validate.
   * @return a new instance of this class.
   */
  public static UniqueRowsAelMetaValidator init( UniqueRowsAelMeta uniqueRowsAelMeta,
                                                 Set<SparkOperation> expectedOutputs,
                                                 Set<SparkOperation> expectedErrorOutputs ) {
    return new UniqueRowsAelMetaValidator( uniqueRowsAelMeta, expectedOutputs, expectedErrorOutputs );
  }

  /**
   * Runs simple validation on the UniqueRowsAelMeta model object.
   * <p>
   * Returns successfully if there are no validation erros.
   * <p>
   * Throws Exception if there are validation errors
   */
  public void validate() {
    this.validateBasicStepLevelInfo();
    //this.validateOutputs();

    if ( this.hasValidationErrors() ) {
      throw new SparkEngineException( this.buildExceptionMessage() );
    }
  }

  protected void validateBasicStepLevelInfo() {
    if ( uniqueRowsAelMeta.isAddCounterToOputut()
      && ( uniqueRowsAelMeta.getCounterField() == null || uniqueRowsAelMeta.getCounterField().isEmpty() ) ) {
      validationErrors.add( BaseMessages.getString( PKG, VALIDATION_MESSAGE_COUNTER_ROW_CHECK ) );
    }

    if ( uniqueRowsAelMeta.isRedirectDuplicateRow()
      && ( uniqueRowsAelMeta.getDuplicateRowErrorDescription() == null || uniqueRowsAelMeta
      .getDuplicateRowErrorDescription().isEmpty() ) ) {
      validationErrors.add( BaseMessages.getString( PKG, VALIDATION_MESSAGE_REDIRECT_DUP_ROW_CHECK ) );
    }
  }

  protected void validateOutputs() {
    // There must be at least 1 normal output defined
    if ( expectedOutputs == null || expectedOutputs.isEmpty() ) {
      validationErrors.add( BaseMessages.getString( PKG, VALIDATION_MESSAGE_INVALID_HOPS_AT_LEAST_ONE_NORMAL ) );
    }

    if ( expectedErrorOutputs != null && expectedErrorOutputs.size() > 1 ) {
      validationErrors.add( BaseMessages.getString( PKG, VALIDATION_MESSAGE_INVALID_HOPS_MORE_THANK_1_ERROR ) );
    }

    if ( uniqueRowsAelMeta.isRedirectDuplicateRow() && ( expectedErrorOutputs == null
      || expectedErrorOutputs.size() != 1 ) ) {
      validationErrors.add( BaseMessages.getString( PKG, VALIDATION_MESSAGE_INVALID_HOPS_REDIRECT_BUT_NO_ERROR_HOP ) );
    }

    if ( !uniqueRowsAelMeta.isRedirectDuplicateRow() && ( expectedErrorOutputs != null && !expectedErrorOutputs
      .isEmpty() ) ) {
      validationErrors.add( BaseMessages.getString( PKG, VALIDATION_MESSAGE_INVALID_HOPS_NO_REDIRECT_BUT_ERROR_HOP ) );
    }
  }

  private boolean hasValidationErrors() {
    return !validationErrors.isEmpty();
  }

  private String buildExceptionMessage() {
    StringBuilder sb = new StringBuilder();

    sb.
      append( "\n  Unique Rows Validation Errors:\n" );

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
