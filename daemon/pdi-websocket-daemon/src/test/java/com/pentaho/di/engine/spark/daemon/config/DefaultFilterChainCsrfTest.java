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

import jakarta.servlet.Filter;
import jakarta.servlet.http.Cookie;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.mock.web.MockServletContext;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.context.support.AnnotationConfigWebApplicationContext;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

/**
 * The fallback filter chain (no OAuth2 provider configured): POSTs still need the CSRF token, and a client can get it,
 * from the XSRF-TOKEN cookie of any earlier answer. Before, the token lived in the HTTP session where no client could
 * read it, so every POST (cancel included) was refused with 403.
 */
public class DefaultFilterChainCsrfTest {
  private AnnotationConfigWebApplicationContext context;
  private MockMvc mvc;

  @Configuration
  @EnableWebSecurity
  @EnableWebMvc
  static class Config {
    @Bean
    SecurityFilterChain chain( HttpSecurity http ) throws Exception {
      return new WebSecurityConfig().defaultFilterChain( http );
    }

    @Bean
    Api api() {
      return new Api();
    }
  }

  @RestController
  static class Api {
    @GetMapping( "/api/v1/requests/active" )
    String active() {
      return "[]";
    }

    @PostMapping( "/api/v1/request/r1/cancel" )
    String cancel() {
      return "cancelled";
    }
  }

  @Before
  public void start() {
    context = new AnnotationConfigWebApplicationContext();
    context.setServletContext( new MockServletContext() );
    context.register( Config.class );
    context.refresh();
    mvc = MockMvcBuilders.webAppContextSetup( context )
      .addFilters( context.getBean( "springSecurityFilterChain", Filter.class ) ).build();
  }

  @After
  public void stop() {
    context.close();
  }

  @Test
  public void aGetIsAllowedAndHandsOutTheTokenCookie() throws Exception {
    MvcResult result = mvc.perform( get( "/api/v1/requests/active" ) ).andReturn();
    assertEquals( 200, result.getResponse().getStatus() );
    Cookie token = result.getResponse().getCookie( "XSRF-TOKEN" );
    assertNotNull( "the XSRF-TOKEN cookie", token );
    assertEquals( "readable by the web UI's script", false, token.isHttpOnly() );
  }

  @Test
  public void aPostWithoutTheTokenIsRefused() throws Exception {
    assertEquals( 403, mvc.perform( post( "/api/v1/request/r1/cancel" ) ).andReturn().getResponse().getStatus() );
  }

  @Test
  public void aPostWithTheTokenFromTheCookieGetsThrough() throws Exception {
    Cookie token = mvc.perform( get( "/api/v1/requests/active" ) ).andReturn().getResponse().getCookie( "XSRF-TOKEN" );
    MvcResult result = mvc.perform( post( "/api/v1/request/r1/cancel" ).cookie( token )
      .header( "X-XSRF-TOKEN", token.getValue() ) ).andReturn();
    assertEquals( 200, result.getResponse().getStatus() );
    assertEquals( "cancelled", result.getResponse().getContentAsString() );
  }

  @Test
  public void aPostWithAWrongTokenIsRefused() throws Exception {
    Cookie token = mvc.perform( get( "/api/v1/requests/active" ) ).andReturn().getResponse().getCookie( "XSRF-TOKEN" );
    assertEquals( 403, mvc.perform( post( "/api/v1/request/r1/cancel" ).cookie( token )
      .header( "X-XSRF-TOKEN", "not-the-token" ) ).andReturn().getResponse().getStatus() );
  }
}
