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

package com.pentaho.di.engine.spark.annotations;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Annotation to map Spark operations to specific step IDs in a Pentaho Data Integration (PDI) pipeline.
 * <p>
 * This annotation is used to associate a Spark operation implementation with one or more step IDs.
 * Step IDs are unique identifiers for steps in a PDI transformation, and this mapping ensures that
 * the correct Spark operation is executed for the corresponding step.
 * </p>
 *
 * <p><b>Usage example:</b></p>
 * <pre>
 * &#64;SparkOperationMapping(stepIds = {"StepID1", "StepID2"})
 * public class MySparkOperation {
 *   // Implementation of the Spark operation
 * }
 * </pre>
 * <p>
 * Example : {@link com.pentaho.di.engine.spark.impl.ops.DummySparkOperation}
 */
@Documented
@Retention( RetentionPolicy.RUNTIME )
@Target( ElementType.TYPE )
public @interface SparkOperationMapping {
  /**
   * Specifies the step IDs that this Spark operation is mapped to.
   * <p>
   * Each step ID corresponds to a specific step in a PDI transformation. The Spark operation
   * implementation annotated with this mapping will be executed for the specified step IDs.
   * </p>
   *
   * @return an array of step IDs
   */
  String[] stepIds();

  /**
   * Specifies the factory method that this Spark operation is mapped to.
   * <p>
   * Each method corresponds to the factory method of the Spark Operation implementation.
   * Default is "factory", which is the method that creates an instance of the Spark operation.
   * </p>
   *
   * @return an array of step IDs
   */
  String factoryMethod() default "factory";
}
