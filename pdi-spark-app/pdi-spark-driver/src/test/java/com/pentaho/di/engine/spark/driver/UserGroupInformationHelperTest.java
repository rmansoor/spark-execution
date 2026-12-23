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

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.engine.model.ActingPrincipal;

import java.io.IOException;
import java.security.Principal;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.when;
import static org.pentaho.di.core.util.Assert.assertTrue;

/**
 * Unit tests for UserGroupInformationHelper.
 *
 * @author fcamara
 */
@RunWith( MockitoJUnitRunner.class )
public class UserGroupInformationHelperTest {
  private static final String KRB_PRINCIPAL = "kerbPrincip";
  private static final String KRB_KTAB = "/keytab/keytabfile.keytab";
  private static final String USERNAME = "suzy";
  private static UserGroupInformation CURRENT_USER;

  @Mock private Principal principal;

  @Before
  public void setUp() {
    //Set principal
    when( principal.getName() ).thenReturn( USERNAME );

    try {
      CURRENT_USER = UserGroupInformation.getCurrentUser();
    } catch ( IOException e ) {
      CURRENT_USER = null;
    }
  }

  @Test
  public void testNullsAndEmpty() throws IOException {
    UserGroupInformation ugi1 =
      UserGroupInformationHelper.getUserGroupInformation( null, KRB_KTAB, principal, false );
    UserGroupInformation ugi2 =
      UserGroupInformationHelper.getUserGroupInformation( KRB_PRINCIPAL, null, principal, false );
    UserGroupInformation ugi3 =
      UserGroupInformationHelper.getUserGroupInformation( null, null, principal, false );

    assertEquals( CURRENT_USER, ugi1 );
    assertEquals( CURRENT_USER, ugi2 );
    assertEquals( CURRENT_USER, ugi3 );

    ugi1 =
      UserGroupInformationHelper.getUserGroupInformation( StringUtils.EMPTY, KRB_KTAB, principal, false );
    ugi2 =
      UserGroupInformationHelper.getUserGroupInformation( KRB_PRINCIPAL, StringUtils.EMPTY, principal, false );
    ugi3 =
      UserGroupInformationHelper.getUserGroupInformation( StringUtils.EMPTY, StringUtils.EMPTY, principal, false );

    assertEquals( CURRENT_USER, ugi1 );
    assertEquals( CURRENT_USER, ugi2 );
    assertEquals( CURRENT_USER, ugi3 );
  }

  @Test
  public void testProxy() throws IOException {
    UserGroupInformation ugi =
      UserGroupInformationHelper.getUserGroupInformation( KRB_PRINCIPAL, KRB_KTAB, principal, false );

    assertTrue( ugi.getAuthenticationMethod().equals( UserGroupInformation.AuthenticationMethod.PROXY ) );
    assertTrue( USERNAME.equals( ugi.getUserName() ) );
    assertEquals( CURRENT_USER, ugi.getRealUser() );
  }

  @Test
  public void testProxyDisabled() throws IOException {
    UserGroupInformation ugi =
      UserGroupInformationHelper.getUserGroupInformation( KRB_PRINCIPAL, KRB_KTAB, principal, true );

    assertTrue( ugi.getAuthenticationMethod().equals( UserGroupInformation.AuthenticationMethod.SIMPLE ) );
    assertEquals( CURRENT_USER, ugi );
  }

  @Test
  public void testAnonymous() throws IOException {
    UserGroupInformation ugi =
      UserGroupInformationHelper.getUserGroupInformation( KRB_PRINCIPAL, KRB_KTAB, ActingPrincipal.ANONYMOUS, true );

    assertTrue( ugi.getAuthenticationMethod().equals( UserGroupInformation.AuthenticationMethod.SIMPLE ) );
    assertEquals( CURRENT_USER, ugi );
  }
}
