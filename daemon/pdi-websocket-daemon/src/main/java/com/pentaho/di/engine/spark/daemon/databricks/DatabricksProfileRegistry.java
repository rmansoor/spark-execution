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

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

/**
 * The Databricks profiles an administrator configured in the daemon's properties:
 * <pre>
 * databricks.profiles.prod.host=https://dbc-12345678-abcd.cloud.databricks.com
 * databricks.profiles.prod.authType=OAUTH_M2M
 * databricks.profiles.prod.clientId=11111111-2222-3333-4444-555555555555
 * databricks.profiles.prod.secretRef=env:DATABRICKS_PROD_CLIENT_SECRET
 * </pre>
 * A profile with {@code authType=PAT} has no {@code clientId}. The credential is only ever a reference
 * ({@code env:NAME} or {@code file:/path}). A property that looks like a literal credential is refused at startup.
 */
public final class DatabricksProfileRegistry {

  public static final String PREFIX = "databricks.profiles.";

  private static final Set<String> KNOWN = Set.of( "host", "authtype", "clientid", "secretref" );
  /** Names a careless administrator might use to paste a credential into the configuration. */
  private static final Set<String> LITERAL_SECRET_NAMES =
    Set.of( "token", "pat", "secret", "clientsecret", "password", "accesstoken" );

  private final Map<String, DatabricksProfile> profiles;

  private DatabricksProfileRegistry( Map<String, DatabricksProfile> profiles ) {
    this.profiles = Collections.unmodifiableMap( profiles );
  }

  /**
   * Builds the registry from daemon properties. Only keys that start with {@value #PREFIX} are read.
   *
   * @throws IllegalArgumentException for an incomplete or unsafe profile. Messages name the profile and the property,
   *                                  and never include a property value
   */
  public static DatabricksProfileRegistry fromProperties( Map<String, String> properties ) {
    Map<String, Map<String, String>> byProfile = new LinkedHashMap<>();
    for ( Map.Entry<String, String> entry : new java.util.TreeMap<>( properties ).entrySet() ) {
      String key = entry.getKey();
      if ( !key.startsWith( PREFIX ) ) {
        continue;
      }
      String rest = key.substring( PREFIX.length() );
      int dot = rest.lastIndexOf( '.' );
      if ( dot <= 0 || dot == rest.length() - 1 ) {
        throw new IllegalArgumentException( "Invalid property " + key + ": use " + PREFIX + "<name>.<setting>" );
      }
      String profile = rest.substring( 0, dot );
      String setting = rest.substring( dot + 1 ).toLowerCase( java.util.Locale.ROOT );
      if ( LITERAL_SECRET_NAMES.contains( setting ) ) {
        throw new IllegalArgumentException( "Property " + key + " would hold a credential in the configuration."
          + " Use " + PREFIX + profile + ".secretRef=env:NAME or file:/path instead" );
      }
      if ( !KNOWN.contains( setting ) ) {
        throw new IllegalArgumentException( "Unknown Databricks profile setting " + key
          + ". Known settings: host, authType, clientId, secretRef" );
      }
      byProfile.computeIfAbsent( profile, p -> new LinkedHashMap<>() ).put( setting, entry.getValue() );
    }
    Map<String, DatabricksProfile> result = new LinkedHashMap<>();
    for ( Map.Entry<String, Map<String, String>> entry : byProfile.entrySet() ) {
      result.put( entry.getKey(), build( entry.getKey(), entry.getValue() ) );
    }
    return new DatabricksProfileRegistry( result );
  }

  private static DatabricksProfile build( String name, Map<String, String> settings ) {
    String authText = settings.get( "authtype" );
    DatabricksAuthType authType;
    try {
      authType = authText == null || authText.isBlank() ? DatabricksAuthType.OAUTH_M2M
        : DatabricksAuthType.valueOf( authText.trim().toUpperCase( java.util.Locale.ROOT ) );
    } catch ( IllegalArgumentException e ) {
      throw new IllegalArgumentException( "Databricks profile " + name + ": authType must be OAUTH_M2M or PAT" );
    }
    SecretReference credential;
    try {
      credential = SecretReference.parse( settings.get( "secretref" ) );
    } catch ( IllegalArgumentException e ) {
      throw new IllegalArgumentException( "Databricks profile " + name + ": secretRef must be env:NAME or file:/path" );
    }
    return new DatabricksProfile( name, settings.get( "host" ), authType, settings.get( "clientid" ), credential );
  }

  /** @return the profile with this name, if configured */
  public Optional<DatabricksProfile> find( String name ) {
    return Optional.ofNullable( name == null ? null : profiles.get( name ) );
  }

  /** @return the profile, or an exception that names the configured profiles and shows no credential */
  public DatabricksProfile require( String name ) {
    return find( name ).orElseThrow( () -> new IllegalArgumentException(
      "Unknown Databricks profile '" + name + "'. Configured profiles: " + names() ) );
  }

  /** @return the configured profile names, sorted. This is what Spoon may show; it holds no host or credential. */
  public Set<String> names() {
    return new TreeSet<>( profiles.keySet() );
  }

  public Collection<DatabricksProfile> all() {
    return profiles.values();
  }

  public boolean isEmpty() {
    return profiles.isEmpty();
  }
}
