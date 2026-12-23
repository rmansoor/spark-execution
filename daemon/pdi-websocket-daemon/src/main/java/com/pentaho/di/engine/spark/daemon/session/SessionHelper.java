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

package com.pentaho.di.engine.spark.daemon.session;

import com.google.common.base.Strings;
import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import org.pentaho.di.engine.model.ActingPrincipal;
import org.pentaho.di.i18n.BaseMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.security.Principal;

/**
 * This class has methods that are used by one or more classes avoiding duplicated code.
 *
 * @author fcamara
 */
@Component
public class SessionHelper {
  private static final Class<?> PKG = SessionHelper.class;

  static final String ANONYMOUS_USER = "ANONYMOUS_USER";
  private static final Logger LOG = LoggerFactory.getLogger( SessionHelper.class );
  // Message keys
  private static final String DETERMINING_USER_ID = "SessionHelper.DeterminingUserId";
  private static final String USING_AUTHENTICATED_USER = "SessionHelper.UsingAuthenticatedUser";
  private static final String USING_ANONYMOUS_USER = "SessionHelper.UsingAnonymousUser";

  /**
   * Returns the user identification or {@value #ANONYMOUS_USER } in the case of anonymous
   *
   * @param config          driver execution attributes
   * @param actingPrincipal request user information
   * @return a string with the user identification
   */
  public String getUserId( ApplicationProperties config, Principal actingPrincipal ) {
    String userId = ANONYMOUS_USER;
    LOG.debug( BaseMessages.getString( PKG, DETERMINING_USER_ID,
      config.isDisableProxyUser(),
      actingPrincipal != null ? actingPrincipal.getName() : "null" ) );

    if ( !config.isDisableProxyUser()
      && actingPrincipal != null
      && !ActingPrincipal.ANONYMOUS.equals( actingPrincipal )
      && !Strings.isNullOrEmpty( actingPrincipal.getName() ) ) {
      userId = actingPrincipal.getName();
      LOG.debug( BaseMessages.getString( PKG, USING_AUTHENTICATED_USER, userId ) );
    } else {
      LOG.debug( BaseMessages.getString( PKG, USING_ANONYMOUS_USER ) );
    }

    return userId;
  }
}
