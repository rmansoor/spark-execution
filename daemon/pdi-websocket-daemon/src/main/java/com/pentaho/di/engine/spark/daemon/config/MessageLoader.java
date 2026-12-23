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

package com.pentaho.di.engine.spark.daemon.config;

import org.springframework.context.support.ResourceBundleMessageSource;
import org.springframework.stereotype.Service;

import java.util.Locale;

/**
 * Get message from the resource bundle with Locale
 */
@Service
public class MessageLoader {
  private static final String DFAULT_MESSAGES = "messages/messages";
  private static final String MESSAGES = "%s/messages/messages";
  private ResourceBundleMessageSource messageSource;

  public MessageLoader() {
    messageSource = new ResourceBundleMessageSource();
    messageSource.setBasename( DFAULT_MESSAGES );
  }

  /**
   * Messages from the resource bundle with locale for the specified package
   *
   * @param packageClass class from where we extract the package
   */
  public MessageLoader( Class packageClass ) {
    messageSource = new ResourceBundleMessageSource();
    messageSource.setBasename(
      String.format( MESSAGES, packageClass == null ? DFAULT_MESSAGES : packageClass.getPackage().getName() ) );
  }

  /**
   * Get a formatted localized message associated with specified code using the arguments
   *
   * @param code key associated with the message
   * @param args arguments used to format the message
   * @return formatted localized message
   */
  public String get( String code, Object... args ) {
    return messageSource.getMessage( code, args, Locale.getDefault() );
  }

  /**
   * Get a formatted localized message associated with specified code
   *
   * @param code key associated with the message
   * @return localized message
   */
  public String get( String code ) {
    return get( code, new Object[ 0 ] );
  }

}
