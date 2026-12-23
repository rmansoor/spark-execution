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

import jakarta.validation.ConstraintValidator;
import jakarta.validation.ConstraintValidatorContext;

public class ApplicationPropertyValidator implements ConstraintValidator<ApplicationPropertyValidate, Object> {
  private static final MessageLoader MESSAGES_LOADER = new MessageLoader( ApplicationPropertyValidator.class );

  @Override public void initialize( ApplicationPropertyValidate mandatoryValidate ) {
    //Not implemented and cannot throw unsupported exception
  }

  @Override public boolean isValid( Object obj, ConstraintValidatorContext constraintValidatorContext ) {
    if ( obj == null ) {
      return true;
    }

    boolean valid = MandatoryValidator.isValid( obj, constraintValidatorContext, MESSAGES_LOADER );
    boolean testResult = ListValuesValidator.isValid( obj, constraintValidatorContext, MESSAGES_LOADER );
    valid = testResult ? valid : testResult;
    testResult = ArchivesValidator.isValid( obj, constraintValidatorContext, MESSAGES_LOADER );
    valid = testResult ? valid : testResult;
    testResult = PathValidator.isValid( obj, constraintValidatorContext, MESSAGES_LOADER );
    valid = testResult ? valid : testResult;
    testResult = PortValidator.isValid( obj, constraintValidatorContext, MESSAGES_LOADER );
    valid = testResult ? valid : testResult;
    testResult = SecurityValidator.isValid( obj, constraintValidatorContext, MESSAGES_LOADER );
    valid = testResult ? valid : testResult;
    testResult = SSLValidator.isValid( obj, constraintValidatorContext, MESSAGES_LOADER );
    valid = testResult ? valid : testResult;
    testResult = MemSizeValidator.isValid( obj, constraintValidatorContext, MESSAGES_LOADER );
    valid = testResult ? valid : testResult;
    testResult = TimeUnitValidator.isValid( obj, constraintValidatorContext, MESSAGES_LOADER );
    valid = testResult ? valid : testResult;
    testResult = URLValidator.isValid( obj, constraintValidatorContext, MESSAGES_LOADER );
    valid = testResult ? valid : testResult;

    return valid;
  }
}
