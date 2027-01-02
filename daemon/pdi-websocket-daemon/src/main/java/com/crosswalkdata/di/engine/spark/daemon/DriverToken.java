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

package com.crosswalkdata.di.engine.spark.daemon;

import com.pentaho.di.engine.spark.daemon.databricks.SecretReference;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import java.util.Map;

/**
 * The shared token a Spark driver shows when it connects back to the daemon (S2). Pan and the driver both use
 * {@code /execution}; only the driver sends driver messages (fetching its request, events, session closed). When the
 * daemon has a token ({@code daemon.driver.token.secretRef}, {@code env:NAME} or {@code file:/path}), the handshake
 * records whether the connection carried it in {@value #HEADER}, and the endpoint refuses driver messages from a
 * connection that did not. Without a token nothing changes.
 *
 * <p>The token is read each time (a rotated value is picked up) and never logged or echoed.
 */
public final class DriverToken {
  /** The handshake header the driver sends; its own header, so a Kerberos Authorization header is left alone. */
  public static final String HEADER = "X-PDI-Driver-Token";
  /** The environment variable the driver reads the token from. */
  public static final String ENV = "PDI_DAEMON_TOKEN";
  /** The environment variable naming the PEM file of the CA the driver trusts for a wss callback. */
  public static final String CA_ENV = "PDI_DAEMON_CA";
  /** The session user property set at the handshake: the connection showed the right token. */
  public static final String AUTHENTICATED = "PDI_DRIVER_TOKEN_OK";

  private DriverToken() {
  }

  /** @return the token the daemon expects, or null when none is configured */
  public static String expected( String secretRef ) {
    if ( secretRef == null || secretRef.isBlank() ) {
      return null;
    }
    String value = SecretReference.parse( secretRef.trim() ).resolve().reveal();
    return value == null || value.isBlank() ? null : value.trim();
  }

  /** Constant-time comparison; false for a missing value on either side. */
  public static boolean matches( String expected, String presented ) {
    if ( expected == null || presented == null ) {
      return false;
    }
    return MessageDigest.isEqual( expected.getBytes( StandardCharsets.UTF_8 ),
      presented.trim().getBytes( StandardCharsets.UTF_8 ) );
  }

  /** The header's value from handshake headers (the name in any case), or null. */
  public static String presented( Map<String, List<String>> headers ) {
    if ( headers == null ) {
      return null;
    }
    for ( Map.Entry<String, List<String>> e : headers.entrySet() ) {
      if ( HEADER.equalsIgnoreCase( e.getKey() ) && e.getValue() != null && !e.getValue().isEmpty() ) {
        return e.getValue().get( 0 );
      }
    }
    return null;
  }
}
