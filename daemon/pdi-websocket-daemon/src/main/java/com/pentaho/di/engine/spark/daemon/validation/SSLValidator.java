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

public class SSLValidator {
  private static final Logger LOG = LoggerFactory.getLogger( SSLValidator.class );

  private static final String TEST_MODULE = "validation.module.ssl";

  //Error Messages
  private static final String PORT_ERROR_MANDATORY = "ael.ssl.port.error.mandatory";
  private static final String PORT_ERROR_INVALIDPORT = "ael.ssl.port.error.invalidPort";
  private static final String KEY_STORE_MANDATORY = "ael.ssl.key-store.error.mandatory";
  private static final String KEY_STORE_INCORRECT_PATH = "ael.ssl.key-store.error.incorrectPath";
  private static final String KEY_STORE_TYPE_MANDATORY = "ael.ssl.key-store-type.error.mandatory";
  private static final String CERT_TYPE_MANDATORY = "ael.ssl.cert-type.error.mandatory";
  //Warning Messages
  private static final String WRONG_PROTOCOL = "ael.ssl.websocketURL.warning.wrongProtocol";
  private static final String SEC_UNSEC_PORTS_ENABLED = "ael.ssl.websocketURL.warning.secureAndUnsecurePortsEnabled";

  private SSLValidator() {
    throw new IllegalStateException( "Utility class" );
  }

  public static boolean isValid( Object obj, ConstraintValidatorContext constraintValidatorContext,
                                 MessageLoader messages ) {
    boolean valid = true;
    try {
      LOG.debug( messages.get( ValidatorHelper.VLD_START_DBG_MSG, messages.get( TEST_MODULE ) ) );
      //disable default message constraint
      constraintValidatorContext.disableDefaultConstraintViolation();

      String sslEnabled = BeanUtils.getProperty( obj, ValidatorHelper.BEAN_SSL_ENABLED );
      String sslServerPort = BeanUtils.getProperty( obj, ValidatorHelper.BEAN_SSL_SERVER_PORT );
      String sslKeyStorePath = BeanUtils.getProperty( obj, ValidatorHelper.BEAN_SSL_KEYSTORE_PATH );
      String keyStoreType = BeanUtils.getProperty( obj, ValidatorHelper.BEAN_SSL_KEYSTORE_TYPE );
      String sslCertType = BeanUtils.getProperty( obj, ValidatorHelper.BEAN_SSL_CERT_TYPE );
      String websocketURL = BeanUtils.getProperty( obj, ValidatorHelper.BEAN_WEBSOCKET_URL );

      if ( ValidatorHelper.SSL_ENABLED.equalsIgnoreCase( sslEnabled ) ) {
        // validate port not -1
        if ( ValidatorHelper.DISABLE_PORT.equals( sslServerPort ) ) {
          constraintValidatorContext
            .buildConstraintViolationWithTemplate( messages.get( PORT_ERROR_MANDATORY ) )
            .addConstraintViolation();
          valid = false;
        }
        LOG.debug(
          messages.get( ValidatorHelper.TST_RSLT_DBG_MSG, ValidatorHelper.PRPTY_SSL_SERVER_PORT,
            ValidatorHelper.getTestResult( valid ) ) );

        //valid port
        boolean testValidation =
          ValidatorHelper.verifyPort( sslServerPort, messages.get( PORT_ERROR_INVALIDPORT ),
            constraintValidatorContext );
        valid = testValidation ? valid : testValidation;
        LOG.debug(
          messages.get( ValidatorHelper.TST_RSLT_DBG_MSG, ValidatorHelper.PRPTY_SSL_SERVER_PORT,
            ValidatorHelper.getTestResult( testValidation ) ) );

        testValidation = ValidatorHelper.verifyMandatory( sslKeyStorePath, messages.get( KEY_STORE_MANDATORY ),
          constraintValidatorContext );
        valid = testValidation ? valid : testValidation;
        LOG.debug( messages
          .get( ValidatorHelper.TST_RSLT_DBG_MSG, ValidatorHelper.PRPTY_SSL_KEYSTORE_PATH,
            ValidatorHelper.getTestResult( testValidation ) ) );

        //key store path exists
        testValidation = ValidatorHelper
          .verifyIfPathExists( sslKeyStorePath, messages.get( KEY_STORE_INCORRECT_PATH ),
            constraintValidatorContext );
        valid = testValidation ? valid : testValidation;
        LOG.debug( messages
          .get( ValidatorHelper.TST_RSLT_DBG_MSG, ValidatorHelper.PRPTY_SSL_KEYSTORE_PATH,
            ValidatorHelper.getTestResult( testValidation ) ) );

        testValidation = ValidatorHelper.verifyMandatory( keyStoreType, messages.get( KEY_STORE_TYPE_MANDATORY ),
          constraintValidatorContext );
        valid = testValidation ? valid : testValidation;
        LOG.debug( messages
          .get( ValidatorHelper.TST_RSLT_DBG_MSG, ValidatorHelper.PRPTY_SSL_KEYSTORE_TYPE,
            ValidatorHelper.getTestResult( testValidation ) ) );

        //cert type
        testValidation = ValidatorHelper.verifyMandatory( sslCertType, messages.get( CERT_TYPE_MANDATORY ),
          constraintValidatorContext );
        valid = testValidation ? valid : testValidation;
        LOG.debug( messages
          .get( ValidatorHelper.TST_RSLT_DBG_MSG, ValidatorHelper.PRPTY_SSL_CERT_TYPE,
            ValidatorHelper.getTestResult( testValidation ) ) );

        //if ssl is enable and wss is not set at websocketURL property show warning message
        validateWebSocket( websocketURL, messages );

        //if secure and unsecure ports show warning message
        String httpPort = BeanUtils.getProperty( obj, ValidatorHelper.BEAN_UNENCRIPTED_PORT );
        if ( httpPort != null && !httpPort.isEmpty() && !ValidatorHelper.DISABLE_PORT.equals( httpPort ) ) {
          //this is only a warning message
          LOG.warn( messages.get( SEC_UNSEC_PORTS_ENABLED ) );
        }
        //We should not test if the ssl port number is used at websocketURL property because load balancer can be used
        //and this may go through a different port
        LOG.debug(
          messages.get( ValidatorHelper.VLD_END_DGB_MSG, messages.get( TEST_MODULE ),
            ValidatorHelper.getTestResult( valid ) ) );
      }
    } catch ( NoSuchMethodException | InvocationTargetException | IllegalAccessException ex ) {
      LOG.error( messages.get( ValidatorHelper.UNEXPECTED_ERROR ), ex );
      constraintValidatorContext.buildConstraintViolationWithTemplate( ex.getMessage() )
        .addConstraintViolation();
      valid = false;
    }
    return valid;
  }

  private static void validateWebSocket( String websocketURL, MessageLoader messages ) {
    if ( websocketURL != null && !websocketURL.isEmpty()
      && !websocketURL.toLowerCase().contains( ValidatorHelper.WS_SSL_SCHEMA ) ) {
      //this only a warning message
      LOG.warn( messages.get( WRONG_PROTOCOL ) );
    }
  }
}
