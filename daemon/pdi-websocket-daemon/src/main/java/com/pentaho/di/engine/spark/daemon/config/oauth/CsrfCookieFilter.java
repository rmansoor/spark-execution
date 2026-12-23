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

package com.pentaho.di.engine.spark.daemon.config.oauth;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.security.web.csrf.CsrfToken;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

/**
 * Eagerly materializes the {@link CsrfToken} on every request so that
 * {@link org.springframework.security.web.csrf.CookieCsrfTokenRepository} writes
 * the {@code XSRF-TOKEN} cookie to the response before the browser makes its first
 * state-changing call.
 *
 * <p>Without this filter, {@link org.springframework.security.web.csrf.CsrfTokenRequestAttributeHandler}
 * defers token generation until something explicitly reads the token, meaning the cookie
 * is never set on GET responses and is unavailable to the SPA when it needs to attach
 * the {@code X-XSRF-TOKEN} header on POST requests.
 */
public class CsrfCookieFilter extends OncePerRequestFilter {

  @Override
  public void doFilterInternal( HttpServletRequest request, HttpServletResponse response, FilterChain filterChain )
    throws ServletException, IOException {
    CsrfToken csrfToken = (CsrfToken) request.getAttribute( CsrfToken.class.getName() );
    if ( csrfToken != null ) {
      // Accessing the token value forces CookieCsrfTokenRepository to write the
      // XSRF-TOKEN cookie into the current response.
      csrfToken.getToken();
    }
    filterChain.doFilter( request, response );
  }
}
