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

import org.pentaho.di.trans.step.StepErrorMeta;

import java.util.List;

/**
 * Model class that holds all the information that the user has configured for the Unique Rows step
 * <p>
 * This is a simplified version of the information from the existing org.pentaho.di.trans.steps.uniquerows
 * .UniqueRowsMeta and org.pentaho.di.trans.steps.uniquerowsbyhashset.UniqueRowsByHashSetMeta Refactored here Refactored
 * here to simplify AEL code.
 * <p>
 * DataMappers will be used to map from the UniqueRowsMeta to this class.
 * <p>
 * Created by Joe Rice - 2/22/2018
 */
public class UniqueRowsAelMeta {
  protected String stepName;
  protected List<UniqueRowsCompareField> compareFields;
  protected Boolean isAddCounterToOputut;
  protected String counterField;
  protected Boolean isRedirectDuplicateRow;
  protected String duplicateRowErrorDescription;
  protected Boolean hasIgnoreCaseFields = false;
  protected StepErrorMeta stepErrorMeta;

  public String getStepName() {
    return stepName;
  }

  public void setStepName( String stepName ) {
    this.stepName = stepName;
  }

  public List<UniqueRowsCompareField> getCompareFields() {
    return compareFields;
  }

  public void setCompareFields(
    List<UniqueRowsCompareField> compareFields ) {
    this.compareFields = compareFields;
  }

  public Boolean isAddCounterToOputut() {
    return isAddCounterToOputut;
  }

  public void setAddCounterToOputut( Boolean addCounterToOputut ) {
    isAddCounterToOputut = addCounterToOputut;
  }

  public String getCounterField() {
    return counterField;
  }

  public void setCounterField( String counterField ) {
    this.counterField = counterField;
  }

  public Boolean isRedirectDuplicateRow() {
    return isRedirectDuplicateRow;
  }

  public void setRedirectDuplicateRow( Boolean redirectDuplicateRow ) {
    isRedirectDuplicateRow = redirectDuplicateRow;
  }

  public String getDuplicateRowErrorDescription() {
    return duplicateRowErrorDescription;
  }

  public void setDuplicateRowErrorDescription( String duplicateRowErrorDescription ) {
    this.duplicateRowErrorDescription = duplicateRowErrorDescription;
  }

  public Boolean hasIgnoreCaseFields() {
    return hasIgnoreCaseFields;
  }

  public void setHasIgnoreCaseFields( Boolean hasIgnoreCaseFields ) {
    this.hasIgnoreCaseFields = hasIgnoreCaseFields;
  }

  public Boolean hasCompareFields() {
    return compareFields != null && !compareFields.isEmpty();
  }

  public StepErrorMeta getStepErrorMeta() {
    return stepErrorMeta;
  }

  public void setStepErrorMeta( StepErrorMeta stepErrorMeta ) {
    this.stepErrorMeta = stepErrorMeta;
    // Adjust the null value to match kettle behavior by making it string.
    if ( this.isRedirectDuplicateRow() && this.getDuplicateRowErrorDescription() == null ) {
      this.setDuplicateRowErrorDescription( "null" );
    }
  }
}
