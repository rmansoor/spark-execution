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

public class SecurityValidator {
  private static final Logger LOG = LoggerFactory.getLogger( SecurityValidator.class );
  private static final String TEST_MODULE = "validation.module.security";
  private static final String RELATION_FIELDS_TST = "Related Fields";
  private static final String PATH_VLD_TST = "Path Field";

  //Error messages
  private static final String KEYTAB_ERROR_MNDT = "keytabLocation.error.mandatory";
  private static final String KRB_PRNC_ERROR_MNDT = "kerberosPrincipal.error.mandatory";
  private static final String KEYTAB_ERROR_INCPTH = "keytabLocation.error.incorrectPath";
  private static final String HTTP_KEYTAB_ERROR_MNDT = "http.security.keytabLocation.error.mandatory";
  private static final String HTTP_PRINCIPAL_ERROR_MNDT = "http.security.Principal.error.mandatory";
  private static final String HTTP_KEYTAB_ERROR_INCPTH = "http.security.keytabLocation.error.incorrectPath";
  private static final String DRV_KEYTAB_ERROR_MNDT = "driver.security.keytabLocation.error.mandatory";
  private static final String DRV_PRINCIPAL_ERROR_MNDT = "driver.security.Principal.error.mandatory";
  private static final String DRV_KEYTAB_ERROR_INCPTH = "driver.security.keytabLocation.error.incorrectPath";

  //Debug Message
  private static final String TST_RLT_DBG_MSG = "validator.debug.relatedFieldsTestmessage";

  private SecurityValidator() {
    throw new IllegalStateException( "Utility class" );
  }

  public static boolean isValid( Object obj, ConstraintValidatorContext constraintValidatorContext,
                                 MessageLoader messages ) {
    boolean valid = true;
    try {
      LOG.debug( messages.get( ValidatorHelper.VLD_START_DBG_MSG, messages.get( TEST_MODULE ) ) );
      //disable default message constraint
      constraintValidatorContext.disableDefaultConstraintViolation();

      //validate if keytablocation is set then kerberosPrincipal must also be set
      valid = isValidRelatedValues( obj, ValidatorHelper.BEAN_KEYTABLOCATION, ValidatorHelper.BEAN_KRB_PRINCIPAL,
        KEYTAB_ERROR_MNDT,
        KRB_PRNC_ERROR_MNDT,
        ValidatorHelper.PRPTY_KEYTABLOCATION, ValidatorHelper.PRPTY_KRB_PRINCIPAL, valid, constraintValidatorContext,
        messages );

      //validate keytablocation path exists
      valid = isValidPath( obj, ValidatorHelper.BEAN_KEYTABLOCATION, KEYTAB_ERROR_INCPTH,
        ValidatorHelper.PRPTY_KEYTABLOCATION, valid,
        constraintValidatorContext, messages );

      //validate if http.security.keytabLocation is set then http.security.principal must also be set
      valid =
        isValidRelatedValues( obj, ValidatorHelper.BEAN_HTTP_SEC_KEYTAB, ValidatorHelper.BEAN_HTTP_SEC_PRINCIPAL,
          HTTP_KEYTAB_ERROR_MNDT,
          HTTP_PRINCIPAL_ERROR_MNDT,
          ValidatorHelper.PRPTY_HTTP_SEC_KEYTAB, ValidatorHelper.PRPTY_HTTP_SEC_PRINCIPAL, valid,
          constraintValidatorContext, messages );

      //validate http.security.keytabLocation path exists
      valid =
        isValidPath( obj, ValidatorHelper.BEAN_HTTP_SEC_KEYTAB, HTTP_KEYTAB_ERROR_INCPTH,
          ValidatorHelper.PRPTY_HTTP_SEC_KEYTAB, valid,
          constraintValidatorContext, messages );

      //validate if driver.security.keytabLocation is set then driver.security.principal must also be set
      valid = isValidRelatedValues( obj, ValidatorHelper.BEAN_DRV_SEC_KEYTAB, ValidatorHelper.BEAN_DRV_SEC_PRINCIPAL,
        DRV_KEYTAB_ERROR_MNDT,
        DRV_PRINCIPAL_ERROR_MNDT,
        ValidatorHelper.PRPTY_DRV_SEC_KEYTAB, ValidatorHelper.PRPTY_DRV_SEC_PRINCIPAL, valid,
        constraintValidatorContext, messages );

      //validate driver.security.keytabLocation path exists
      valid = isValidPath( obj, ValidatorHelper.BEAN_DRV_SEC_KEYTAB, DRV_KEYTAB_ERROR_INCPTH,
        ValidatorHelper.PRPTY_DRV_SEC_KEYTAB, valid,
        constraintValidatorContext, messages );

      LOG.debug( messages
        .get( ValidatorHelper.VLD_END_DGB_MSG, messages.get( TEST_MODULE ), ValidatorHelper.getTestResult( valid ) ) );
    } catch ( NoSuchMethodException | InvocationTargetException | IllegalAccessException ex ) {
      LOG.error( messages.get( ValidatorHelper.UNEXPECTED_ERROR ), ex );
      constraintValidatorContext.buildConstraintViolationWithTemplate( ex.getMessage() )
        .addConstraintViolation();
      valid = false;
    }
    return valid;
  }

  private static boolean isValidRelatedValues( Object obj, String field1, String field2, String errorField1Msg,
                                               String errorField2Msg, String propertyField1, String propertyField2,
                                               boolean valid,
                                               ConstraintValidatorContext constraintValidatorContext,
                                               MessageLoader messages ) throws
    NoSuchMethodException, InvocationTargetException, IllegalAccessException {
    String field1Value = BeanUtils.getProperty( obj, field1 );
    String field2Value = BeanUtils.getProperty( obj, field2 );
    boolean testValidation = ValidatorHelper
      .relatedValues( field1Value, field2Value, messages.get( errorField1Msg ), messages.get( errorField2Msg ),
        constraintValidatorContext );
    LOG.debug( messages
      .get( TST_RLT_DBG_MSG, RELATION_FIELDS_TST, ( propertyField1 + ", " + propertyField2 ),
        ValidatorHelper.getTestResult( testValidation ) ) );
    return testValidation ? valid : testValidation;
  }

  private static boolean isValidPath( Object obj, String beanField, String errorMsg, String propertyField,
                                      boolean valid, ConstraintValidatorContext constraintValidatorContext,
                                      MessageLoader messages ) throws
    NoSuchMethodException, InvocationTargetException, IllegalAccessException {
    String value = BeanUtils.getProperty( obj, beanField );
    boolean testValidation = ValidatorHelper
      .verifyIfPathExists( value, messages.get( errorMsg ), constraintValidatorContext );
    LOG.debug( messages
      .get( TST_RLT_DBG_MSG, PATH_VLD_TST, propertyField, ValidatorHelper.getTestResult( testValidation ) ) );
    return testValidation ? valid : testValidation;
  }
}
