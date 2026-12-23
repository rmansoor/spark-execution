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

package com.pentaho.di.engine.spark.api;

import java.io.Serializable;

/**
 * This class represents a field in some kind of file format.  It is essentially three linked
 * {@link Field Field.class} objects that
 * represent the flow of the field data from pdi to Spark, in the case of output, and from Spark to Pdi, in the case of
 * input.
 * <p>
 * depends on whether it is processing input or output.
 * <table border="1"><tr><td>pdiField</td><td>The pdi field (ValueMetaInterface) coming into the step</td></tr>
 * <tr><td>stagingField</td><td>The pdi field (ValueMetaInterface) that most closely represents the spark type to
 * be written.
 * This type is also guarenteed to be convertable to the outputField which will be a spark type</td></tr>
 * <tr><td>sparkField</td><td>The Spark field (StructType) that the commonStateField will be converted to.</td></tr>
 * </table>
 */
public class FormatField implements Serializable {
  Field pdiField;
  Field stagingField;
  Field sparkField;

  public FormatField( Field pdiField, Field commonStateField, Field sparkField ) {
    this.pdiField = pdiField;
    this.stagingField = commonStateField;
    this.sparkField = sparkField;
  }

  public Field getPdiField() {
    return pdiField;
  }

  public Field getStagingField() {
    return stagingField;
  }

  public Field getSparkField() {
    return sparkField;
  }
}
