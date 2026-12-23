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

public class TimeUnitValidator {
  private static final Logger LOG = LoggerFactory.getLogger( TimeUnitValidator.class );
  private static final String TEST_MODULE = "validation.module.timeUnit";

  //Error messages
  private static final String SPARK_DRIVER_ERROR_INVLD_VAL = "driver.session.timeout.error.invalidValue";
  private static final String SPARK_DRIVER_MXLV_ERROR_INVLD_VAL = "driver.session.maxLiving.timeout.error.invalidValue";
  private static final String SPARK_DRIVER_MXIDL_ERROR_INVLD_VAL = "driver.session.maxIdle.timeout.error.invalidValue";
  private static final String SPARK_DRIVER_FIRST_REQUEST_ERROR_INVLD_VAL = "driver.firstRequest.timeout.error.invalidValue";
  private static final String SPARK_DRIVER_SESSION_MONITOR_ERROR_INVLD_VAL = "driver.session.monitor.time.interval.error.invalidValue";

  private TimeUnitValidator() {
    throw new IllegalStateException( "Utility class" );
  }

  public static boolean isValid( Object obj, ConstraintValidatorContext constraintValidatorContext,
                                 MessageLoader messages ) {
    boolean valid = true;
    try {
      LOG.debug( messages.get( ValidatorHelper.VLD_START_DBG_MSG, messages.get( TEST_MODULE ) ) );
      //disable default message constraint
      constraintValidatorContext.disableDefaultConstraintViolation();

      valid =
        isValid( obj, ValidatorHelper.BEAN_DRV_SESSION_TIMEOUT, SPARK_DRIVER_ERROR_INVLD_VAL,
          ValidatorHelper.PRPTY_DRV_SESSION_TIMEOUT,
          valid, constraintValidatorContext, messages );

      valid =
        isValid( obj, ValidatorHelper.BEAN_DRV_SESSION_MAXLV_TIMEOUT, SPARK_DRIVER_MXLV_ERROR_INVLD_VAL,
          ValidatorHelper.PRPTY_DRV_SESSION_MXLV_TIMEOUT,
          valid, constraintValidatorContext, messages );

      valid =
        isValid( obj, ValidatorHelper.BEAN_DRV_SESSION_MAXIDLE_TIMEOUT, SPARK_DRIVER_MXIDL_ERROR_INVLD_VAL,
          ValidatorHelper.PRPTY_DRV_SESSION_MXIDL_TIMEOUT,
          valid, constraintValidatorContext, messages );

      valid =
        isValid( obj, ValidatorHelper.BEAN_DRV_FIRST_REQUEST_TIMEOUT, SPARK_DRIVER_FIRST_REQUEST_ERROR_INVLD_VAL,
          ValidatorHelper.PRPTY_DRV_FIRST_REQUEST_TIMEOUT,
          valid, constraintValidatorContext, messages );

      valid =
        isValid( obj, ValidatorHelper.BEAN_DRV_SESSION_MONITOR_TIME_INTERVAL, SPARK_DRIVER_SESSION_MONITOR_ERROR_INVLD_VAL,
          ValidatorHelper.PRPTY_DRV_SESSION_MONITOR_TIME_INTERVAL,
          valid, constraintValidatorContext, messages );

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
      ValidatorHelper.verifyTimeUnits( value, messages.get( errorMsg ), constraintValidatorContext );
    LOG.debug( messages
      .get( ValidatorHelper.TST_RSLT_DBG_MSG, propertyField, ValidatorHelper.getTestResult( testValidation ) ) );
    return testValidation ? valid : testValidation;
  }
}
