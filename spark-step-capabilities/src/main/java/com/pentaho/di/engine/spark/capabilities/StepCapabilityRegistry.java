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

package com.pentaho.di.engine.spark.capabilities;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.BufferedReader;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Maps a step id to its {@link StepCapability} set. Lookups ignore case.
 *
 * <p>The built-in data comes from {@code step-capabilities.txt} and {@code native-steps.txt} in this jar.
 * An override file replaces or adds entries. Its location is the system property
 * {@value #OVERRIDE_PROPERTY}. Both files use one entry per line; {@code #} starts a comment.
 * Capability lines look like {@code StepId = INPUT, SIDE_EFFECT}. A step with no entry is {@code ROW_LOCAL}.
 */
public final class StepCapabilityRegistry {

  public static final String OVERRIDE_PROPERTY = "pdi.spark.step.capabilities.override";
  static final String BUILT_IN_RESOURCE = "step-capabilities.txt";
  static final String NATIVE_RESOURCE = "native-steps.txt";
  static final String SPARK_ONLY_RESOURCE = "spark-only-steps.txt";

  private static volatile StepCapabilityRegistry instance;

  private final Map<String, Set<StepCapability>> capabilities;
  private final List<String> nativeSteps;
  private final List<String> sparkOnlySteps;

  StepCapabilityRegistry( Map<String, Set<StepCapability>> capabilities, List<String> nativeSteps ) {
    this( capabilities, nativeSteps, loadStepList( SPARK_ONLY_RESOURCE ) );
  }

  StepCapabilityRegistry( Map<String, Set<StepCapability>> capabilities, List<String> nativeSteps,
                          List<String> sparkOnlySteps ) {
    this.capabilities = capabilities;
    this.nativeSteps = nativeSteps;
    this.sparkOnlySteps = sparkOnlySteps;
  }

  /** @return the registry built from the jar data plus the optional override file */
  public static StepCapabilityRegistry getInstance() {
    StepCapabilityRegistry local = instance;
    if ( local == null ) {
      synchronized ( StepCapabilityRegistry.class ) {
        local = instance;
        if ( local == null ) {
          String override = System.getProperty( OVERRIDE_PROPERTY );
          local = load( override == null || override.isBlank() ? null : Paths.get( override ) );
          instance = local;
        }
      }
    }
    return local;
  }

  /**
   * Builds a registry from the built-in data and an optional override file.
   *
   * @param overrideFile file with extra or replacement capability lines, or null
   */
  public static StepCapabilityRegistry load( Path overrideFile ) {
    Map<String, Set<StepCapability>> map = new HashMap<>();
    try ( InputStream in = StepCapabilityRegistry.class.getResourceAsStream( BUILT_IN_RESOURCE ) ) {
      if ( in == null ) {
        throw new IllegalStateException( "Missing resource " + BUILT_IN_RESOURCE );
      }
      parseCapabilities( new InputStreamReader( in, StandardCharsets.UTF_8 ), BUILT_IN_RESOURCE, map );
      if ( overrideFile != null ) {
        try ( Reader r = Files.newBufferedReader( overrideFile, StandardCharsets.UTF_8 ) ) {
          parseCapabilities( r, overrideFile.toString(), map );
        }
      }
    } catch ( IOException e ) {
      throw new UncheckedIOException( "Cannot read step capabilities", e );
    }
    return new StepCapabilityRegistry( map, loadStepList( NATIVE_RESOURCE ), loadStepList( SPARK_ONLY_RESOURCE ) );
  }

  private static List<String> loadStepList( String resource ) {
    List<String> result = new ArrayList<>();
    try ( InputStream in = StepCapabilityRegistry.class.getResourceAsStream( resource ) ) {
      if ( in == null ) {
        throw new IllegalStateException( "Missing resource " + resource );
      }
      BufferedReader reader = new BufferedReader( new InputStreamReader( in, StandardCharsets.UTF_8 ) );
      String line;
      while ( ( line = reader.readLine() ) != null ) {
        String s = stripComment( line );
        if ( !s.isEmpty() ) {
          result.add( s );
        }
      }
    } catch ( IOException e ) {
      throw new UncheckedIOException( "Cannot read step list " + resource, e );
    }
    return Collections.unmodifiableList( result );
  }

  private static void parseCapabilities( Reader reader, String source, Map<String, Set<StepCapability>> target )
    throws IOException {
    BufferedReader br = new BufferedReader( reader );
    String line;
    int number = 0;
    while ( ( line = br.readLine() ) != null ) {
      number++;
      String s = stripComment( line );
      if ( s.isEmpty() ) {
        continue;
      }
      int eq = s.indexOf( '=' );
      if ( eq <= 0 || eq == s.length() - 1 ) {
        throw new IllegalArgumentException( source + ":" + number + ": expected 'StepId = CAPABILITY[, CAPABILITY]'" );
      }
      String id = s.substring( 0, eq ).trim();
      Set<StepCapability> set = EnumSet.noneOf( StepCapability.class );
      for ( String name : s.substring( eq + 1 ).split( "," ) ) {
        try {
          set.add( StepCapability.valueOf( name.trim().toUpperCase( Locale.ROOT ) ) );
        } catch ( IllegalArgumentException e ) {
          throw new IllegalArgumentException( source + ":" + number + ": unknown capability '" + name.trim() + "'" );
        }
      }
      target.put( key( id ), Collections.unmodifiableSet( set ) );
    }
  }

  private static String stripComment( String line ) {
    int hash = line.indexOf( '#' );
    return ( hash >= 0 ? line.substring( 0, hash ) : line ).trim();
  }

  private static String key( String stepId ) {
    return stepId.toLowerCase( Locale.ROOT );
  }

  /** @return the capabilities of the step; {@code ROW_LOCAL} when the step has no entry */
  public Set<StepCapability> getCapabilities( String stepId ) {
    if ( stepId == null ) {
      return EnumSet.of( StepCapability.ROW_LOCAL );
    }
    Set<StepCapability> set = capabilities.get( key( stepId ) );
    return set == null ? EnumSet.of( StepCapability.ROW_LOCAL ) : set;
  }

  /** @return true if the step has the capability */
  public boolean has( String stepId, StepCapability capability ) {
    return getCapabilities( stepId ).contains( capability );
  }

  /** @return true if every capability of the step is parallel safe, so no forced coalescing is needed */
  public boolean isParallelSafe( String stepId ) {
    return getCapabilities( stepId ).stream().allMatch( StepCapability::isParallelSafe );
  }

  /** @return ids of the steps that have a native Spark operation */
  public List<String> getNativeSteps() {
    return nativeSteps;
  }

  /** @return true if the step has a native Spark operation */
  public boolean isNative( String stepId ) {
    return stepId != null && nativeSteps.stream().anyMatch( s -> s.equalsIgnoreCase( stepId ) );
  }

  /** @return ids of the steps that run only on the Spark engine */
  public List<String> getSparkOnlySteps() {
    return sparkOnlySteps;
  }

  /** @return true if the step runs only on the Spark engine (the Kettle engine cannot run it) */
  public boolean isSparkOnly( String stepId ) {
    return stepId != null && sparkOnlySteps.stream().anyMatch( s -> s.equalsIgnoreCase( stepId ) );
  }
}
