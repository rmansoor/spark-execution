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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.function.Function;

/**
 * Where a profile's credential is stored: the name of an environment variable ({@code env:NAME}) or a file that holds
 * only the value ({@code file:/path}). The daemon's configuration holds the reference, never the value, so the value
 * cannot reach a {@code .ktr}, a run configuration export, a log line or a Spark property.
 */
public final class SecretReference {

  private static final String ENV_PREFIX = "env:";
  private static final String FILE_PREFIX = "file:";

  private final String reference;
  private final Function<String, String> environment;

  private SecretReference( String reference, Function<String, String> environment ) {
    this.reference = reference;
    this.environment = environment;
  }

  /**
   * @param reference {@code env:NAME} or {@code file:/path}
   * @throws IllegalArgumentException for anything else, including a bare value, so a pasted token is refused
   */
  public static SecretReference parse( String reference ) {
    return parse( reference, System::getenv );
  }

  static SecretReference parse( String reference, Function<String, String> environment ) {
    if ( reference == null || reference.isBlank() ) {
      throw new IllegalArgumentException( "A secret reference is required: env:NAME or file:/path" );
    }
    String ref = reference.trim();
    if ( ref.startsWith( ENV_PREFIX ) && ref.length() > ENV_PREFIX.length() ) {
      return new SecretReference( ref, environment );
    }
    if ( ref.startsWith( FILE_PREFIX ) && ref.length() > FILE_PREFIX.length() ) {
      return new SecretReference( ref, environment );
    }
    // The text is not echoed: it may be the secret itself.
    throw new IllegalArgumentException( "A secret reference must be env:NAME or file:/path, not a value" );
  }

  /**
   * @return the secret, read now so a rotated value is picked up
   * @throws IllegalStateException if the variable or file is missing or empty. The message names the reference only.
   */
  public Secret resolve() {
    try {
      String value;
      if ( reference.startsWith( ENV_PREFIX ) ) {
        value = environment.apply( reference.substring( ENV_PREFIX.length() ) );
      } else {
        Path file = Paths.get( reference.substring( FILE_PREFIX.length() ) );
        value = Files.readString( file, StandardCharsets.UTF_8 );
      }
      return new Secret( value );
    } catch ( IOException | IllegalArgumentException e ) {
      throw new IllegalStateException( "Cannot read the secret from " + reference, null );
    }
  }

  /** @return the reference, such as {@code env:DATABRICKS_TOKEN}. It is not the secret. */
  public String getReference() {
    return reference;
  }

  @Override
  public String toString() {
    return reference;
  }
}
