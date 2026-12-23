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

import com.pentaho.di.engine.spark.api.PentahoSparkField;

/**
 * Model class that holds all the information related to a compare field.
 * <p>
 * Created by Joe Rice - 2/22/2018
 */
public class UniqueRowsCompareField {
  private static final String IGNORE_CASE_FIELD_PREFIX_NAME = "upper_";
  private PentahoSparkField compareField;
  private boolean isIgnoreCase;

  public PentahoSparkField getCompareField() {
    return compareField;
  }

  public void setCompareField( PentahoSparkField compareField ) {
    this.compareField = compareField;
  }

  public boolean isIgnoreCase() {
    return isIgnoreCase;
  }

  public void setIgnoreCase( boolean ignoreCase ) {
    isIgnoreCase = ignoreCase;
  }

  public String getFieldNameCase() {
    return isIgnoreCase ? IGNORE_CASE_FIELD_PREFIX_NAME + compareField.getFieldName() : compareField.getFieldName();
  }
}
