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

package com.pentaho.di.engine.spark.driver;

import org.pentaho.di.i18n.BaseMessages;

/**
 * Created by rfellows on 4/17/17.
 */
public class Messages {
  public static final Class<Messages> PKG = Messages.class;

  private Messages() {
    // Private constructor prevents instantiation of utility classes
  }

  public static String getString( String key ) {
    return BaseMessages.getString( PKG, key );
  }

  public static String getString( String key, String param1 ) {
    return BaseMessages.getString( PKG, key, param1 );
  }

  public static String getString( String key, String param1, String param2 ) {
    return BaseMessages.getString( PKG, key, param1, param2 );
  }

  public static String getString( String key, String param1, String param2, String param3 ) {
    return BaseMessages.getString( PKG, key, param1, param2, param3 );
  }

  public static String getString( String key, String param1, String param2, String param3, String param4 ) {
    return BaseMessages.getString( PKG, key, param1, param2, param3, param4 );
  }

  public static String getString(
    String key, String param1, String param2, String param3, String param4, String param5 ) {
    return BaseMessages.getString( PKG, key, param1, param2, param3, param4, param5 );
  }

  public static String getString( String key, String param1, String param2, String param3, String param4,
                                  String param5, String param6 ) {
    return BaseMessages.getString( PKG, key, param1, param2, param3, param4, param5, param6 );
  }
}
