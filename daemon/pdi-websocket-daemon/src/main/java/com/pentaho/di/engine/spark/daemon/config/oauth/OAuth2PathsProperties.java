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

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * OAuth2 endpoint paths configuration using @Value annotations.
 */
@Component
public class OAuth2PathsProperties {

  @Value( "${oauth2.paths.api-path:/api/**}" )
  private String apiPath;

  @Value( "${oauth2.paths.oauth2-path:/oauth2/**}" )
  private String oauth2Path;

  @Value( "${oauth2.paths.login-oauth2-path:/login/oauth2/**}" )
  private String loginOAuth2Path;

  @Value( "${oauth2.paths.api-auth-providers-path:/api/v1/auth/providers}" )
  private String apiAuthProvidersPath;

  @Value( "${oauth2.paths.api-auth-logout-path:/api/v1/auth/logout}" )
  private String apiAuthLogoutPath;

  @Value( "${oauth2.paths.api-requests-cancel-path:/api/v1/request/*/cancel}" )
  private String apiRequestsCancelPath;

  @Value( "${oauth2.paths.login-success-url:/}" )
  private String loginSuccessUrl;

  @Value( "${oauth2.paths.oauth2-authorization-base-path:/oauth2/authorization}" )
  private String oauth2AuthorizationBasePath;

  public String getApiPath() {
    return apiPath;
  }

  public String getOauth2Path() {
    return oauth2Path;
  }

  public String getLoginOAuth2Path() {
    return loginOAuth2Path;
  }

  public String getApiAuthProvidersPath() {
    return apiAuthProvidersPath;
  }

  public String getApiAuthLogoutPath() {
    return apiAuthLogoutPath;
  }

  public String getApiRequestsCancelPath() {
    return apiRequestsCancelPath;
  }

  public String getLoginSuccessUrl() {
    return loginSuccessUrl;
  }

  public String getOauth2AuthorizationBasePath() {
    return oauth2AuthorizationBasePath;
  }
}
