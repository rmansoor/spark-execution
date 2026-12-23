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

import org.apache.hadoop.security.UserGroupInformation;
import org.pentaho.di.engine.model.ActingPrincipal;
import org.pentaho.di.i18n.BaseMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.security.Principal;

import static com.google.common.base.Strings.isNullOrEmpty;

/**
 * This class creates the user and group information for hadoop
 *
 * @author fcamara
 */
public class UserGroupInformationHelper {
  private static final String EXECUTING_UGI = "UserGroupInformationHelper.ExecutingUGI";
  private static Class<?> PKG = UserGroupInformationHelper.class;
  private static final Logger LOG = LoggerFactory.getLogger( PKG );

  private UserGroupInformationHelper() {
    // Private constructor prevents instantiation of utility classes
  }

  /**
   * Creates the user and group information for hadoop
   *
   * @param kerbPrincipal    kerberos principal
   * @param kerbKeyTab       kerberos keytab
   * @param actingPrinc      principal with the user information
   * @param disableProxyUser false if proxy is enable, true otherwise
   * @return user group information for hadoop
   * @throws IOException if login fails
   */
  public static UserGroupInformation getUserGroupInformation(
    String kerbPrincipal, String kerbKeyTab, Principal actingPrinc,
    boolean disableProxyUser ) throws IOException {
    org.apache.hadoop.security.UserGroupInformation ugi;
    if ( !isNullOrEmpty( kerbPrincipal ) && !isNullOrEmpty( kerbKeyTab ) ) {

      ugi = org.apache.hadoop.security.UserGroupInformation.loginUserFromKeytabAndReturnUGI(
        kerbPrincipal, kerbKeyTab );
      if ( !disableProxyUser && !ActingPrincipal.ANONYMOUS.equals( actingPrinc ) ) {
        ugi = org.apache.hadoop.security.UserGroupInformation.createProxyUser( actingPrinc.getName(), ugi );
      }
    } else {
      ugi = org.apache.hadoop.security.UserGroupInformation.getCurrentUser();
    }
    LOG.debug( BaseMessages.getString( PKG, EXECUTING_UGI, ugi.toString() ) );
    return ugi;
  }
}
