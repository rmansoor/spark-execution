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

package com.pentaho.di.engine.spark.daemon.validation;

import com.pentaho.di.engine.spark.daemon.config.MessageLoader;
import org.apache.commons.beanutils.BeanUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.validation.ConstraintValidatorContext;

import java.lang.reflect.InvocationTargetException;

public class MandatoryValidator {
  private static final Logger LOG = LoggerFactory.getLogger( MandatoryValidator.class );
  private static final String TEST_MODULE = "validation.module.mandatory";

  //Error messages
  private static final String WEBSOCKET_URL_ERROR_MNDT = "websocketURL.error.mandatory";
  private static final String HADOOOP_USER_ERROR_MNDT = "hadoopUser.error.mandatory";
  private static final String SPARK_HOME_ERROR_MNDT = "sparkHome.error.mandatory";
  private static final String SPARK_MASTER_ERROR_MNDT = "sparkMaster.error.mandatory";
  private static final String SPARK_DEPLOY_MODE_ERROR_MNDT = "sparkDeployMode.error.mandatory";
  private static final String SPARK_APP_ERROR_MNDT = "sparkApp.error.mandatory";
  private static final String SPARK_APP_JAR_ERROR_MNDT = "sparkAppJar.error.mandatory";
  private static final String SPARK_APP_CLASS_ERROR_MNDT = "sparkAppClass.error.mandatory";
  private static final String SPARK_DRIVER_MEMORY_ERROR_MNDT = "sparkDriverMemory.error.mandatory";
  private static final String SPARK_EXECUTOR_MEMORY_ERROR_MNDT = "sparkExecutorMemory.error.mandatory";

  private MandatoryValidator() {
    throw new IllegalStateException( "Utility class" );
  }

  public static boolean isValid( Object obj, ConstraintValidatorContext constraintValidatorContext,
                                 MessageLoader messages ) {
    boolean valid;
    try {
      LOG.debug( messages.get( ValidatorHelper.VLD_START_DBG_MSG, messages.get( TEST_MODULE ) ) );
      //disable default message constraint
      constraintValidatorContext.disableDefaultConstraintViolation();
      //Mandatory fields
      valid =
        isValid( obj, ValidatorHelper.BEAN_WEBSOCKET_URL, WEBSOCKET_URL_ERROR_MNDT, ValidatorHelper.PRPTY_WEBSOCKET_URL,
          true,
          constraintValidatorContext, messages );

      valid =
        isValid( obj, ValidatorHelper.BEAN_HADOOP_USER, HADOOOP_USER_ERROR_MNDT, ValidatorHelper.PRPTY_HADOOP_USER,
          valid,
          constraintValidatorContext, messages );

      valid =
        isValid( obj, ValidatorHelper.BEAN_SPARK_HOME, SPARK_HOME_ERROR_MNDT, ValidatorHelper.PRPTY_SPARK_HOME, valid,
          constraintValidatorContext, messages );

      valid =
        isValid( obj, ValidatorHelper.BEAN_SPARK_MASTER, SPARK_MASTER_ERROR_MNDT, ValidatorHelper.PRPTY_SPARK_MASTER,
          valid,
          constraintValidatorContext, messages );

      valid =
        isValid( obj, ValidatorHelper.BEAN_SPARK_DEPLOY_MODE, SPARK_DEPLOY_MODE_ERROR_MNDT,
          ValidatorHelper.PRPTY_SPARK_DEPLOY_MODE, valid,
          constraintValidatorContext, messages );

      valid =
        isValid( obj, ValidatorHelper.BEAN_SPARK_APP, SPARK_APP_ERROR_MNDT, ValidatorHelper.PRPTY_SPARK_APP, valid,
          constraintValidatorContext, messages );

      valid =
        isValid( obj, ValidatorHelper.BEAN_SPARK_JAR, SPARK_APP_JAR_ERROR_MNDT, ValidatorHelper.PRPTY_SPARK_JAR,
          valid,
          constraintValidatorContext, messages );

      valid =
        isValid( obj, ValidatorHelper.BEAN_SPARK_CLASS, SPARK_APP_CLASS_ERROR_MNDT, ValidatorHelper.PRPTY_SPARK_CLASS,
          valid,
          constraintValidatorContext, messages );

      valid =
        isValid( obj, ValidatorHelper.BEAN_SPARK_DRIVER_MEMORY, SPARK_DRIVER_MEMORY_ERROR_MNDT,
          ValidatorHelper.PRPTY_SPARK_DRIVER_MEMORY,
          valid,
          constraintValidatorContext, messages );

      valid = isValid( obj, ValidatorHelper.BEAN_SPARK_EXECUTOR_MEMORY, SPARK_EXECUTOR_MEMORY_ERROR_MNDT,
        ValidatorHelper.PRPTY_SPARK_EXECUTOR_MEMORY, valid,
        constraintValidatorContext, messages );

      LOG.debug( messages.get( ValidatorHelper.VLD_END_DGB_MSG, messages.get( TEST_MODULE ),
        ValidatorHelper.getTestResult( valid ) ) );
    } catch ( NoSuchMethodException | InvocationTargetException | IllegalAccessException ex ) {
      LOG.error( messages.get( ValidatorHelper.UNEXPECTED_ERROR ), ex );
      constraintValidatorContext.buildConstraintViolationWithTemplate( ex.getMessage() )
        .addConstraintViolation();
      valid = false;
    }
    return valid;
  }

  private static boolean isValid( Object obj, String beanField, String errorMsg, String propertyField, boolean valid,
                                  ConstraintValidatorContext constraintValidatorContext, MessageLoader messages ) throws
    NoSuchMethodException, InvocationTargetException, IllegalAccessException {
    String value = BeanUtils.getProperty( obj, beanField );
    boolean testValidation =
      ValidatorHelper.verifyMandatory( value, messages.get( errorMsg ), constraintValidatorContext );
    LOG.debug( messages
      .get( ValidatorHelper.TST_RSLT_DBG_MSG, propertyField, ValidatorHelper.getTestResult( testValidation ) ) );
    return testValidation && valid;
  }
}
