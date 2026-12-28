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

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * How the daemon launches on Databricks ({@code spark.master=databricks}), from {@code databricks.launch.*}:
 * <pre>
 * databricks.launch.profile=prod                    # a profile from databricks.profiles.* (workspace and sign-in)
 * databricks.launch.sparkVersion=16.4.x-scala2.13   # Databricks runtime of the job cluster
 * databricks.launch.nodeType=i3.xlarge
 * databricks.launch.workers=2
 * databricks.launch.libraries=/Volumes/main/pdi/artifacts/pdi-spark-driver.jar,...
 * databricks.launch.policyId=                       # optional: a cluster policy
 * databricks.launch.timeoutSeconds=7200             # optional: the run's time limit (0 = none)
 * </pre>
 * Compute is a new job cluster per run in dedicated (single user) access mode; standard mode and serverless are out
 * of the MVP (design 4). The settings name a profile and hold no credential.
 */
public final class DatabricksLaunchSettings {
  public static final String PREFIX = "databricks.launch.";

  private final String profile;
  private final String sparkVersion;
  private final String nodeType;
  private final int workers;
  private final List<String> libraries;
  private final String policyId;
  private final int timeoutSeconds;

  DatabricksLaunchSettings( String profile, String sparkVersion, String nodeType, int workers, List<String> libraries,
                            String policyId, int timeoutSeconds ) {
    this.profile = profile;
    this.sparkVersion = sparkVersion;
    this.nodeType = nodeType;
    this.workers = workers;
    this.libraries = List.copyOf( libraries );
    this.policyId = policyId;
    this.timeoutSeconds = timeoutSeconds;
  }

  /** @param property reads one property, null when it is not set */
  public static DatabricksLaunchSettings from( Function<String, String> property ) {
    String profile = required( property, "profile" );
    String sparkVersion = required( property, "sparkVersion" );
    String nodeType = required( property, "nodeType" );
    int workers = number( property, "workers", 1, 0, 500 );
    List<String> libraries = Arrays.stream( required( property, "libraries" ).split( "," ) )
      .map( String::trim ).filter( s -> !s.isEmpty() ).collect( Collectors.toList() );
    for ( String library : libraries ) {
      String lower = library.toLowerCase( Locale.ROOT );
      if ( !library.startsWith( "/Volumes/" ) || !lower.endsWith( ".jar" ) ) {
        throw new IllegalArgumentException( PREFIX + "libraries: " + library
          + " is not a jar in a Unity Catalog volume (/Volumes/<catalog>/<schema>/<volume>/...jar)" );
      }
    }
    String policyId = property.apply( PREFIX + "policyId" );
    return new DatabricksLaunchSettings( profile, sparkVersion, nodeType, workers, libraries,
      policyId == null || policyId.isBlank() ? null : policyId.trim(), number( property, "timeoutSeconds", 7200, 0,
        172_800 ) );
  }

  public static DatabricksLaunchSettings from( Map<String, String> properties ) {
    return from( properties::get );
  }

  private static String required( Function<String, String> property, String name ) {
    String value = property.apply( PREFIX + name );
    if ( value == null || value.isBlank() ) {
      throw new IllegalArgumentException( PREFIX + name + " is required for spark.master=databricks" );
    }
    return value.trim();
  }

  private static int number( Function<String, String> property, String name, int fallback, int min, int max ) {
    String value = property.apply( PREFIX + name );
    if ( value == null || value.isBlank() ) {
      return fallback;
    }
    try {
      int n = Integer.parseInt( value.trim() );
      if ( n < min || n > max ) {
        throw new IllegalArgumentException( PREFIX + name + " must be between " + min + " and " + max );
      }
      return n;
    } catch ( NumberFormatException e ) {
      throw new IllegalArgumentException( PREFIX + name + " must be a whole number" );
    }
  }

  public String getProfile() {
    return profile;
  }

  public String getSparkVersion() {
    return sparkVersion;
  }

  public String getNodeType() {
    return nodeType;
  }

  public int getWorkers() {
    return workers;
  }

  public List<String> getLibraries() {
    return libraries;
  }

  /** Null when no policy is set. */
  public String getPolicyId() {
    return policyId;
  }

  public int getTimeoutSeconds() {
    return timeoutSeconds;
  }

  @Override public boolean equals( Object o ) {
    return o instanceof DatabricksLaunchSettings && toString().equals( o.toString() );
  }

  @Override public int hashCode() {
    return Objects.hash( toString() );
  }

  @Override public String toString() {
    return "DatabricksLaunchSettings{profile=" + profile + ", sparkVersion=" + sparkVersion + ", nodeType=" + nodeType
      + ", workers=" + workers + ", libraries=" + libraries + ", policyId=" + policyId + ", timeoutSeconds="
      + timeoutSeconds + "}";
  }
}
