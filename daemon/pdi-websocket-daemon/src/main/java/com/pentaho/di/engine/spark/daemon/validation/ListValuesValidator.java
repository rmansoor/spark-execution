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
import jakarta.validation.ConstraintValidatorContext;
import org.apache.commons.beanutils.BeanUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.InvocationTargetException;

/**
 * Validator for checking if deploy mode and master are valid.
 */
public class ListValuesValidator {
  private static final Logger LOG = LoggerFactory.getLogger( ListValuesValidator.class );

  private static final String TEST_MODULE = "validation.module.listValues";
  private static final String SPARK_MASTER_ERROR_INCORRECTVALUES = "sparkMaster.error.incorrectValue";
  private static final String SPARK_DEPLOY_MODE_ERROR_INCORRECTVALUES = "sparkDeployMode.error.incorrectValue";


  private ListValuesValidator() {
    throw new IllegalStateException( "Utility class" );
  }

  /**
   * Validates the properties of the given object against predefined lists of acceptable values.
   *
   * @param obj the object to validate
   * @param constraintValidatorContext the context for constraint validation
   * @param messages the message loader for localized messages
   * @return true if all properties are valid, false otherwise
   */
  public static boolean isValid( Object obj, ConstraintValidatorContext constraintValidatorContext,
                                 MessageLoader messages ) {
    boolean valid = true;
    try {
      LOG.debug( messages.get( ValidatorHelper.VLD_START_DBG_MSG, messages.get( TEST_MODULE ) ) );
      //disable default message constraint
      constraintValidatorContext.disableDefaultConstraintViolation();

      valid = isValidSparkMaster( obj, ValidatorHelper.BEAN_SPARK_MASTER,
        SPARK_MASTER_ERROR_INCORRECTVALUES, ValidatorHelper.PRPTY_SPARK_MASTER, valid,
        constraintValidatorContext, messages );

      valid = isValidDeployMode( obj, ValidatorHelper.BEAN_SPARK_DEPLOY_MODE,
        SPARK_DEPLOY_MODE_ERROR_INCORRECTVALUES, ValidatorHelper.PRPTY_SPARK_DEPLOY_MODE, valid,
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

  /**
   * Validates the Spark master URL property of the given object.
   *
   * @param obj the object containing the property to validate
   * @param beanField the name of the property to validate
   * @param errorMsg the error message key to use if validation fails
   * @param propertyField the property field name for logging/debugging
   * @param valid the current validity state to combine with this validation
   * @param constraintValidatorContext the context for constraint validation
   * @param messages the message loader for localized messages
   * @return true if the property is valid, false otherwise
   * @throws NoSuchMethodException if the property getter does not exist
   * @throws InvocationTargetException if the property getter throws an exception
   * @throws IllegalAccessException if the property getter is inaccessible
   */
  private static boolean isValidSparkMaster( Object obj, String beanField, String errorMsg, String propertyField,
                                            boolean valid, ConstraintValidatorContext constraintValidatorContext,
                                            MessageLoader messages ) throws
    NoSuchMethodException, InvocationTargetException, IllegalAccessException {
    String value = BeanUtils.getProperty( obj, beanField );
    boolean testValidation = ValidatorHelper
      .verifyMasterUrl( value, messages.get( errorMsg ), constraintValidatorContext );
    LOG.debug( messages
      .get( ValidatorHelper.TST_RSLT_DBG_MSG, propertyField, ValidatorHelper.getTestResult( testValidation ) ) );
    return testValidation ? valid : testValidation;
  }

  /**
   * Validates the deploy mode property of the given object.
   *
   * @param obj the object containing the property to validate
   * @param beanField the name of the property to validate
   * @param errorMsg the error message key to use if validation fails
   * @param propertyField the property field name for logging/debugging
   * @param valid the current validity state to combine with this validation
   * @param constraintValidatorContext the context for constraint validation
   * @param messages the message loader for localized messages
   * @return true if the property is valid, false otherwise
   * @throws NoSuchMethodException if the property getter does not exist
   * @throws InvocationTargetException if the property getter throws an exception
   * @throws IllegalAccessException if the property getter is inaccessible
   */
  private static boolean isValidDeployMode( Object obj, String beanField, String errorMsg, String propertyField,
                                             boolean valid, ConstraintValidatorContext constraintValidatorContext,
                                             MessageLoader messages ) throws
    NoSuchMethodException, InvocationTargetException, IllegalAccessException {
    String value = BeanUtils.getProperty( obj, beanField );
    boolean testValidation = ValidatorHelper
      .verifyDeployMode( value, messages.get( errorMsg ), constraintValidatorContext );
    LOG.debug( messages
      .get( ValidatorHelper.TST_RSLT_DBG_MSG, propertyField, ValidatorHelper.getTestResult( testValidation ) ) );
    return testValidation ? valid : testValidation;
  }
}
