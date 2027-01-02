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
 * databricks.launch.libraries=/Volumes/main/pdi/artifacts/pdi-spark-driver.jar,...   # optional with staging
 * databricks.launch.policyId=                       # optional: a cluster policy
 * databricks.launch.timeoutSeconds=7200             # optional: the run's time limit (0 = none)
 *
 * # optional: the daemon puts the PDI driver bundle on a volume itself (ArtifactStager, CWDI-293)
 * databricks.launch.stage.volume=/Volumes/main/pdi/artifacts
 * databricks.launch.stage.bundle=/opt/pdi-spark/pdi-spark-driver.zip     # the app builder's bundle
 * databricks.launch.stage.driverJar=/opt/pdi-spark/pdi-spark-driver.jar
 * databricks.launch.stage.partMegabytes=50          # optional
 * databricks.launch.stage.keepDays=7                # optional: older bundle folders are removed
 *
 * # optional (S2): the driver's callback token, as a secret-scope reference (never the value), and the CA it trusts
 * databricks.launch.driverTokenSecret={{secrets/pdi/daemon-token}}
 * databricks.launch.driverCa=/Volumes/main/pdi/artifacts/daemon-ca.pem
 * # optional: the job cluster delivers its driver and executor logs to this volume folder
 * databricks.launch.clusterLogVolume=/Volumes/main/pdi/artifacts/logs
 * </pre>
 * With staging, each run's cluster gets the staged init script (it unpacks the bundle in /databricks/pdi on every
 * node), the staged driver jar as its first library, and the class path and JVM options for that folder.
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
  private String driverTokenSecret;
  private String driverCa;
  private String clusterLogVolume;
  private final int timeoutSeconds;
  private final Staging staging;

  /** Where the daemon stages the bundle (databricks.launch.stage.*). */
  public static final class Staging {
    private final String volume;
    private final java.nio.file.Path bundle;
    private final java.nio.file.Path driverJar;
    private final int partMegabytes;
    private final int keepDays;

    Staging( String volume, java.nio.file.Path bundle, java.nio.file.Path driverJar, int partMegabytes, int keepDays ) {
      this.volume = volume;
      this.bundle = bundle;
      this.driverJar = driverJar;
      this.partMegabytes = partMegabytes;
      this.keepDays = keepDays;
    }

    public String getVolume() {
      return volume;
    }

    public java.nio.file.Path getBundle() {
      return bundle;
    }

    public java.nio.file.Path getDriverJar() {
      return driverJar;
    }

    public int getPartMegabytes() {
      return partMegabytes;
    }

    public int getKeepDays() {
      return keepDays;
    }

    @Override public String toString() {
      return "Staging{volume=" + volume + ", bundle=" + bundle + ", driverJar=" + driverJar + ", partMegabytes="
        + partMegabytes + ", keepDays=" + keepDays + "}";
    }
  }

  DatabricksLaunchSettings( String profile, String sparkVersion, String nodeType, int workers, List<String> libraries,
                            String policyId, int timeoutSeconds, Staging staging ) {
    this.profile = profile;
    this.sparkVersion = sparkVersion;
    this.nodeType = nodeType;
    this.workers = workers;
    this.libraries = List.copyOf( libraries );
    this.policyId = policyId;
    this.timeoutSeconds = timeoutSeconds;
    this.staging = staging;
  }

  /** @param property reads one property, null when it is not set */
  public static DatabricksLaunchSettings from( Function<String, String> property ) {
    String profile = required( property, "profile" );
    String sparkVersion = required( property, "sparkVersion" );
    String nodeType = required( property, "nodeType" );
    int workers = number( property, "workers", 1, 0, 500 );
    Staging staging = staging( property );
    String libraryList = staging == null ? required( property, "libraries" )
      : java.util.Objects.toString( property.apply( PREFIX + "libraries" ), "" );
    List<String> libraries = Arrays.stream( libraryList.split( "," ) )
      .map( String::trim ).filter( s -> !s.isEmpty() ).collect( Collectors.toList() );
    for ( String library : libraries ) {
      String lower = library.toLowerCase( Locale.ROOT );
      if ( !library.startsWith( "/Volumes/" ) || !lower.endsWith( ".jar" ) ) {
        throw new IllegalArgumentException( PREFIX + "libraries: " + library
          + " is not a jar in a Unity Catalog volume (/Volumes/<catalog>/<schema>/<volume>/...jar)" );
      }
    }
    String policyId = property.apply( PREFIX + "policyId" );
    DatabricksLaunchSettings settings = new DatabricksLaunchSettings( profile, sparkVersion, nodeType, workers,
      libraries, policyId == null || policyId.isBlank() ? null : policyId.trim(),
      number( property, "timeoutSeconds", 7200, 0, 172_800 ), staging );
    String token = property.apply( PREFIX + "driverTokenSecret" );
    if ( token != null && !token.isBlank() ) {
      if ( !SECRET_SCOPE_REFERENCE.matcher( token.trim() ).matches() ) {
        // the value is not repeated: it may be a pasted token
        throw new IllegalArgumentException( PREFIX + "driverTokenSecret must be a secret-scope reference "
          + "{{secrets/<scope>/<key>}}, never the token itself" );
      }
      settings.driverTokenSecret = token.trim();
    }
    String ca = property.apply( PREFIX + "driverCa" );
    if ( ca != null && !ca.isBlank() ) {
      if ( !ca.trim().startsWith( "/Volumes/" ) ) {
        throw new IllegalArgumentException( PREFIX + "driverCa: " + ca.trim() + " is not a file in a Unity Catalog "
          + "volume (/Volumes/...)" );
      }
      settings.driverCa = ca.trim();
    }
    String logs = property.apply( PREFIX + "clusterLogVolume" );
    if ( logs != null && !logs.isBlank() ) {
      if ( !logs.trim().startsWith( "/Volumes/" ) ) {
        throw new IllegalArgumentException( PREFIX + "clusterLogVolume: " + logs.trim() + " is not a Unity Catalog "
          + "volume folder (/Volumes/...)" );
      }
      settings.clusterLogVolume = logs.trim();
    }
    return settings;
  }

  /** The volume folder the job cluster delivers its logs to, or null. */
  public String getClusterLogVolume() {
    return clusterLogVolume;
  }

  private static final java.util.regex.Pattern SECRET_SCOPE_REFERENCE =
    java.util.regex.Pattern.compile( "\\{\\{secrets/[^/{}\\s]+/[^/{}\\s]+\\}\\}" );

  /** The driver's callback token as a secret-scope reference ({{secrets/scope/key}}), or null. */
  public String getDriverTokenSecret() {
    return driverTokenSecret;
  }

  /** The volume path of the CA's PEM file the driver trusts for a wss callback, or null. */
  public String getDriverCa() {
    return driverCa;
  }

  /** The stage.* settings, or null when none is set; volume, bundle and driverJar go together. */
  private static Staging staging( Function<String, String> property ) {
    String volume = property.apply( PREFIX + "stage.volume" );
    String bundle = property.apply( PREFIX + "stage.bundle" );
    String jar = property.apply( PREFIX + "stage.driverJar" );
    if ( isBlank( volume ) && isBlank( bundle ) && isBlank( jar ) ) {
      return null;
    }
    String volumeValue = required( property, "stage.volume" );
    if ( !volumeValue.startsWith( "/Volumes/" ) ) {
      throw new IllegalArgumentException( PREFIX + "stage.volume: " + volumeValue
        + " is not a Unity Catalog volume folder (/Volumes/<catalog>/<schema>/<volume>[/folder])" );
    }
    return new Staging( volumeValue, java.nio.file.Paths.get( required( property, "stage.bundle" ) ),
      java.nio.file.Paths.get( required( property, "stage.driverJar" ) ), number( property, "stage.partMegabytes", 50, 1,
        5 * 1024 ), number( property, "stage.keepDays", 7, 1, 3650 ) );
  }

  private static boolean isBlank( String value ) {
    return value == null || value.isBlank();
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

  /** Null when the daemon doesn't stage the bundle itself. */
  public Staging getStaging() {
    return staging;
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
      + timeoutSeconds + ", staging=" + staging + "}";
  }
}
