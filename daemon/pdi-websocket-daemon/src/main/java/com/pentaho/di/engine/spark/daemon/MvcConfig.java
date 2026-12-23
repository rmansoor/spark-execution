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

package com.pentaho.di.engine.spark.daemon;

import org.springframework.context.annotation.Configuration;
import org.springframework.format.FormatterRegistry;
import org.springframework.http.converter.HttpMessageConverter;
import org.springframework.validation.MessageCodesResolver;
import org.springframework.validation.Validator;
import org.springframework.web.method.support.HandlerMethodArgumentResolver;
import org.springframework.web.method.support.HandlerMethodReturnValueHandler;
import org.springframework.web.servlet.HandlerExceptionResolver;
import org.springframework.web.servlet.config.annotation.AsyncSupportConfigurer;
import org.springframework.web.servlet.config.annotation.ContentNegotiationConfigurer;
import org.springframework.web.servlet.config.annotation.CorsRegistry;
import org.springframework.web.servlet.config.annotation.DefaultServletHandlerConfigurer;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.PathMatchConfigurer;
import org.springframework.web.servlet.config.annotation.ResourceHandlerRegistry;
import org.springframework.web.servlet.config.annotation.ViewControllerRegistry;
import org.springframework.web.servlet.config.annotation.ViewResolverRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import java.util.List;

@Configuration
public class MvcConfig implements WebMvcConfigurer {
  private static final String ERROR_PAGE_CTRL = "/401";
  private static final String ERROR_PAGE_VIEW = "401.html";

  @Override
  public void addViewControllers( ViewControllerRegistry registry ) {
    registry.addViewController( ERROR_PAGE_CTRL ).setViewName( ERROR_PAGE_VIEW );
  }

  @Override
  public void configurePathMatch( PathMatchConfigurer pathMatchConfigurer ) {
    // default setting works
  }

  @Override
  public void configureContentNegotiation( ContentNegotiationConfigurer contentNegotiationConfigurer ) {
    // default setting works
  }

  @Override
  public void configureAsyncSupport( AsyncSupportConfigurer asyncSupportConfigurer ) {
    // default setting works
  }

  @Override
  public void
  configureDefaultServletHandling( DefaultServletHandlerConfigurer defaultServletHandlerConfigurer ) {
    // default setting works
  }

  @Override
  public void addFormatters( FormatterRegistry formatterRegistry ) {
    // default setting works
  }

  @Override
  public void addInterceptors( InterceptorRegistry interceptorRegistry ) {
    // default setting works
  }

  @Override
  public void addResourceHandlers( ResourceHandlerRegistry resourceHandlerRegistry ) {
    // default setting works
  }

  @Override
  public void addCorsMappings( CorsRegistry corsRegistry ) {
    // default setting works
  }

  @Override
  public void configureViewResolvers( ViewResolverRegistry viewResolverRegistry ) {
    // default setting works
  }

  @Override
  public void addArgumentResolvers( List<HandlerMethodArgumentResolver> list ) {
    // default setting works
  }

  @Override
  public void addReturnValueHandlers( List<HandlerMethodReturnValueHandler> list ) {
    // default setting works
  }

  @Override
  public void configureMessageConverters( List<HttpMessageConverter<?>> list ) {
    // default setting works
  }

  @Override
  public void extendMessageConverters( List<HttpMessageConverter<?>> list ) {
    // default setting works
  }

  @Override
  public void configureHandlerExceptionResolvers( List<HandlerExceptionResolver> list ) {
    // default setting works
  }

  @Override
  public void extendHandlerExceptionResolvers( List<HandlerExceptionResolver> list ) {
    // default setting works
  }

  @Override
  public Validator getValidator() {
    return null;
  }

  @Override
  public MessageCodesResolver getMessageCodesResolver() {
    return null;
  }

}
