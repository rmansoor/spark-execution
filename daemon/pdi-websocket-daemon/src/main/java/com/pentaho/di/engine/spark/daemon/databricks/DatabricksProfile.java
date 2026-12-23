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

package com.pentaho.di.engine.spark.daemon.databricks;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.Locale;
import java.util.Objects;

/**
 * An administrator-configured Databricks workspace: host, sign-in method and a reference to the credential. Spoon
 * users choose the profile by name and never see the credential.
 * <p>
 * The profile holds a {@link SecretReference}, never a secret value, and its {@code toString} prints no credential.
 */
public final class DatabricksProfile {

  private final String name;
  private final URI host;
  private final DatabricksAuthType authType;
  private final String clientId;
  private final SecretReference credential;

  /**
   * @param name       profile name, 1 to 64 characters of letters, digits, dot, dash and underscore
   * @param host       workspace URL, https only, no user info, path or query (a trailing slash is dropped)
   * @param authType   the sign-in method
   * @param clientId   the service principal's application (client) ID, required for {@link DatabricksAuthType#OAUTH_M2M}
   *                   and not used for {@link DatabricksAuthType#PAT}. It is an identifier, not a secret
   * @param credential reference to the OAuth client secret or to the personal access token
   */
  public DatabricksProfile( String name, String host, DatabricksAuthType authType, String clientId,
                            SecretReference credential ) {
    if ( name == null || !name.matches( "[A-Za-z0-9._-]{1,64}" ) ) {
      throw new IllegalArgumentException( "Invalid Databricks profile name" );
    }
    this.name = name;
    this.host = parseHost( name, host );
    this.authType = Objects.requireNonNull( authType, "authType" );
    this.credential = Objects.requireNonNull( credential, "credential" );
    if ( authType == DatabricksAuthType.OAUTH_M2M && ( clientId == null || clientId.isBlank() ) ) {
      throw new IllegalArgumentException( "Databricks profile " + name + ": OAUTH_M2M needs a clientId" );
    }
    this.clientId = authType == DatabricksAuthType.OAUTH_M2M ? clientId.trim() : null;
  }

  private static URI parseHost( String name, String host ) {
    String problem = "Databricks profile " + name + ": host must be an https URL such as"
      + " https://dbc-12345678-abcd.cloud.databricks.com";
    if ( host == null || host.isBlank() ) {
      throw new IllegalArgumentException( problem );
    }
    try {
      URI uri = new URI( host.trim().replaceAll( "/+$", "" ) );
      boolean ok = "https".equals( uri.getScheme() == null ? null : uri.getScheme().toLowerCase( Locale.ROOT ) )
        && uri.getHost() != null && uri.getUserInfo() == null && uri.getQuery() == null && uri.getFragment() == null
        && ( uri.getPath() == null || uri.getPath().isEmpty() );
      if ( !ok ) {
        throw new IllegalArgumentException( problem );
      }
      return uri;
    } catch ( URISyntaxException e ) {
      throw new IllegalArgumentException( problem );
    }
  }

  public String getName() {
    return name;
  }

  public URI getHost() {
    return host;
  }

  public DatabricksAuthType getAuthType() {
    return authType;
  }

  /** @return the service principal's client ID, or null for a personal access token profile */
  public String getClientId() {
    return clientId;
  }

  /** @return where the credential is stored. Resolve it only when calling Databricks. */
  public SecretReference getCredential() {
    return credential;
  }

  @Override
  public String toString() {
    return "DatabricksProfile[name=" + name + ", host=" + host + ", authType=" + authType
      + ( clientId == null ? "" : ", clientId=" + clientId ) + ", credential=" + credential + "]";
  }
}
