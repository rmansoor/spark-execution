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

import com.pentaho.di.engine.spark.daemon.config.oauth.CsrfCookieFilter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.springframework.security.web.csrf.CsrfToken;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class CsrfCookieFilterTest {

  private CsrfCookieFilter filter;

  @Mock
  private HttpServletRequest request;

  @Mock
  private HttpServletResponse response;

  @Mock
  private FilterChain filterChain;

  @Before
  public void setUp() {
    filter = new CsrfCookieFilter();
  }

  // =========================================================================
  // Filter chain always continues
  // =========================================================================

  @Test
  public void doFilterInternal_alwaysCallsFilterChain() throws Exception {
    when( request.getAttribute( CsrfToken.class.getName() ) ).thenReturn( null );

    filter.doFilterInternal( request, response, filterChain );

    verify( filterChain ).doFilter( request, response );
  }

  @Test
  public void doFilterInternal_withCsrfToken_callsFilterChain() throws Exception {
    CsrfToken csrfToken = mock( CsrfToken.class );
    when( csrfToken.getToken() ).thenReturn( "test-token-value" );
    when( request.getAttribute( CsrfToken.class.getName() ) ).thenReturn( csrfToken );

    filter.doFilterInternal( request, response, filterChain );

    verify( filterChain ).doFilter( request, response );
  }

  // =========================================================================
  // Token materialization
  // =========================================================================

  @Test
  public void doFilterInternal_whenCsrfTokenPresent_callsGetToken() throws Exception {
    CsrfToken csrfToken = mock( CsrfToken.class );
    when( csrfToken.getToken() ).thenReturn( "3c6fca10-ecdf-483d-bee1-e86cec2124fe" );
    when( request.getAttribute( CsrfToken.class.getName() ) ).thenReturn( csrfToken );

    filter.doFilterInternal( request, response, filterChain );

    // getToken() must be called to force CookieCsrfTokenRepository to write the cookie
    verify( csrfToken ).getToken();
  }

  @Test
  public void doFilterInternal_whenCsrfTokenAbsent_doesNotCallGetToken() throws Exception {
    when( request.getAttribute( CsrfToken.class.getName() ) ).thenReturn( null );

    filter.doFilterInternal( request, response, filterChain );

    // No CsrfToken in request — nothing to materialize, should not throw
    verify( filterChain ).doFilter( request, response );
  }

  // =========================================================================
  // Token attribute key
  // =========================================================================

  @Test
  public void doFilterInternal_readsTokenUsingCsrfTokenClassNameKey() throws Exception {
    CsrfToken csrfToken = mock( CsrfToken.class );
    when( csrfToken.getToken() ).thenReturn( "some-token" );
    when( request.getAttribute( CsrfToken.class.getName() ) ).thenReturn( csrfToken );

    filter.doFilterInternal( request, response, filterChain );

    // Verify the attribute was read using the canonical key (CsrfToken.class.getName())
    verify( request ).getAttribute( CsrfToken.class.getName() );
  }

  @Test
  public void doFilterInternal_doesNotReadOtherAttributes() throws Exception {
    when( request.getAttribute( CsrfToken.class.getName() ) ).thenReturn( null );

    filter.doFilterInternal( request, response, filterChain );

    // Only the CsrfToken attribute should be accessed
    verify( request ).getAttribute( CsrfToken.class.getName() );
    verify( request, never() ).getAttribute( "_csrf" );
  }
}
