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

package com.pentaho.di.engine.spark.daemon.spark;

import org.pentaho.di.core.Const;
import org.pentaho.di.engine.api.remote.ExecutionRequest;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Component;

/**
 * Utility class for handling ExecutionRequest related operations.
 */
@Component
@Scope( BeanDefinition.SCOPE_PROTOTYPE )
public class ExecutionRequestUtil {

  private static final String ENV_PROPERTY_TRANSFORMATION_NAME = Const.INTERNAL_VARIABLE_TRANSFORMATION_NAME;

  /**
   * Retrieves the transformation name from the execution request's environment.
   *
   * @param executionRequest The execution request containing the environment variables.
   * @return The transformation name, or null if not found.
   */
  public String getTransformationName( ExecutionRequest executionRequest ) {
    return (String) executionRequest.getEnvironment().get( ENV_PROPERTY_TRANSFORMATION_NAME );
  }
}
