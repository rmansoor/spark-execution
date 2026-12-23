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

import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import org.apache.commons.lang3.StringUtils;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.engine.model.ActingPrincipal;

import java.security.Principal;

import static org.mockito.Mockito.when;
import static org.pentaho.di.core.util.Assert.assertTrue;

/**
 * Unit tests for SessionHelper.
 *
 * @author fcamara
 */
@RunWith( MockitoJUnitRunner.class )
public class SessionHelperTest {
  private static final String USERNAME = "suzy";

  private SessionHelper sessionHelper;

  @Mock private Principal principal;
  @Mock private ApplicationProperties applicationProperties;

  @Before
  public void setUp() {
    sessionHelper = new SessionHelper();
  }

  @Test
  public void testProxyEnabled() {
    when( applicationProperties.isDisableProxyUser() ).thenReturn( false );
    when( principal.getName() ).thenReturn( USERNAME );

    String userId = sessionHelper.getUserId( applicationProperties, principal );
    assertTrue( USERNAME.equals( userId ) );
  }

  @Test
  public void testProxyWithNullUser() {
    when( applicationProperties.isDisableProxyUser() ).thenReturn( false );
    // null
    when( principal.getName() ).thenReturn( null );

    String userId = sessionHelper.getUserId( applicationProperties, principal );
    assertTrue( SessionHelper.ANONYMOUS_USER.equals( userId ) );

    // empty string
    when( principal.getName() ).thenReturn( StringUtils.EMPTY );

    userId = sessionHelper.getUserId( applicationProperties, principal );
    assertTrue( SessionHelper.ANONYMOUS_USER.equals( userId ) );
  }

  @Test
  public void testProxyWithNullPrincipal() {
    when( applicationProperties.isDisableProxyUser() ).thenReturn( false );

    String userId = sessionHelper.getUserId( applicationProperties, null );
    assertTrue( SessionHelper.ANONYMOUS_USER.equals( userId ) );
  }

  @Test
  public void testProxyWithAnonymousPrincipal() {
    when( applicationProperties.isDisableProxyUser() ).thenReturn( false );

    String userId = sessionHelper.getUserId( applicationProperties, ActingPrincipal.ANONYMOUS );
    assertTrue( SessionHelper.ANONYMOUS_USER.equals( userId ) );
  }

  @Test
  public void testProxyDisabled() {
    when( applicationProperties.isDisableProxyUser() ).thenReturn( true );

    String userId = sessionHelper.getUserId( applicationProperties, null );
    assertTrue( SessionHelper.ANONYMOUS_USER.equals( userId ) );
  }
}
