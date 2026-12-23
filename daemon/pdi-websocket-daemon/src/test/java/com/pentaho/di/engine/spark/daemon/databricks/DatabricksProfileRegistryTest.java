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

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** CWDI-294: daemon-side Databricks profiles. No credential may appear in any message, string or property. */
public class DatabricksProfileRegistryTest {

  private static final String SECRET = "dapi-THE-SECRET-VALUE-123";

  @Rule
  public TemporaryFolder tmp = new TemporaryFolder();

  private static Map<String, String> oauth( String name ) {
    Map<String, String> p = new HashMap<>();
    p.put( "databricks.profiles." + name + ".host", "https://dbc-12345678-abcd.cloud.databricks.com/" );
    p.put( "databricks.profiles." + name + ".authType", "OAUTH_M2M" );
    p.put( "databricks.profiles." + name + ".clientId", "11111111-2222-3333-4444-555555555555" );
    p.put( "databricks.profiles." + name + ".secretRef", "env:DBX_PROD_SECRET" );
    return p;
  }

  private static void assertRejected( Map<String, String> props, String mustMention ) {
    try {
      DatabricksProfileRegistry.fromProperties( props );
      fail( "expected rejection" );
    } catch ( IllegalArgumentException e ) {
      assertTrue( e.getMessage(), e.getMessage().contains( mustMention ) );
      for ( String value : props.values() ) {
        if ( value != null && value.contains( "SECRET" ) ) {
          assertFalse( "message must not repeat a property value", e.getMessage().contains( value ) );
        }
      }
    }
  }

  @Test
  public void readsAnOauthProfile() {
    DatabricksProfileRegistry registry = DatabricksProfileRegistry.fromProperties( oauth( "prod" ) );
    DatabricksProfile profile = registry.require( "prod" );
    assertEquals( "https://dbc-12345678-abcd.cloud.databricks.com", profile.getHost().toString() );
    assertEquals( DatabricksAuthType.OAUTH_M2M, profile.getAuthType() );
    assertEquals( "11111111-2222-3333-4444-555555555555", profile.getClientId() );
    assertEquals( "env:DBX_PROD_SECRET", profile.getCredential().getReference() );
    assertEquals( java.util.Set.of( "prod" ), registry.names() );
  }

  @Test
  public void readsAPatProfileAndAuthTypeDefaultsToOauth() {
    Map<String, String> p = new HashMap<>();
    p.put( "databricks.profiles.dev.host", "https://adb-1.2.azuredatabricks.net" );
    p.put( "databricks.profiles.dev.authType", "pat" );
    p.put( "databricks.profiles.dev.secretRef", "file:/run/secrets/dbx" );
    DatabricksProfile profile = DatabricksProfileRegistry.fromProperties( p ).require( "dev" );
    assertEquals( DatabricksAuthType.PAT, profile.getAuthType() );
    assertNull( profile.getClientId() );

    Map<String, String> noType = oauth( "x" );
    noType.remove( "databricks.profiles.x.authType" );
    assertEquals( DatabricksAuthType.OAUTH_M2M,
      DatabricksProfileRegistry.fromProperties( noType ).require( "x" ).getAuthType() );
  }

  @Test
  public void ignoresUnrelatedProperties() {
    Map<String, String> p = oauth( "prod" );
    p.put( "spark.master", "local" );
    p.put( "websocketURL", "ws://x" );
    assertEquals( 1, DatabricksProfileRegistry.fromProperties( p ).all().size() );
    assertTrue( DatabricksProfileRegistry.fromProperties( new HashMap<>() ).isEmpty() );
  }

  @Test
  public void severalProfilesAreIndependent() {
    Map<String, String> p = oauth( "prod" );
    p.putAll( oauth( "test" ) );
    p.put( "databricks.profiles.test.host", "https://dbc-test.cloud.databricks.com" );
    DatabricksProfileRegistry registry = DatabricksProfileRegistry.fromProperties( p );
    assertEquals( java.util.Set.of( "prod", "test" ), registry.names() );
    assertEquals( "dbc-test.cloud.databricks.com", registry.require( "test" ).getHost().getHost() );
  }

  @Test
  public void aLiteralCredentialPropertyIsRefusedAtStartup() {
    for ( String setting : new String[] { "token", "pat", "secret", "clientSecret", "password", "accessToken" } ) {
      Map<String, String> p = oauth( "prod" );
      p.put( "databricks.profiles.prod." + setting, SECRET );
      assertRejected( p, "databricks.profiles.prod." + setting );
      try {
        DatabricksProfileRegistry.fromProperties( p );
      } catch ( IllegalArgumentException e ) {
        assertFalse( e.getMessage(), e.getMessage().contains( SECRET ) );
      }
    }
  }

  @Test
  public void aPastedValueInSecretRefIsRefusedAndNotEchoed() {
    Map<String, String> p = oauth( "prod" );
    p.put( "databricks.profiles.prod.secretRef", SECRET );
    try {
      DatabricksProfileRegistry.fromProperties( p );
      fail( "expected rejection" );
    } catch ( IllegalArgumentException e ) {
      assertTrue( e.getMessage(), e.getMessage().contains( "secretRef" ) );
      assertFalse( e.getMessage(), e.getMessage().contains( SECRET ) );
    }
  }

  @Test
  public void incompleteOrUnsafeProfilesAreRefused() {
    Map<String, String> noHost = oauth( "prod" );
    noHost.remove( "databricks.profiles.prod.host" );
    assertRejected( noHost, "https" );

    Map<String, String> http = oauth( "prod" );
    http.put( "databricks.profiles.prod.host", "http://dbc.cloud.databricks.com" );
    assertRejected( http, "https" );

    Map<String, String> userInfo = oauth( "prod" );
    userInfo.put( "databricks.profiles.prod.host", "https://user:pw@dbc.cloud.databricks.com" );
    assertRejected( userInfo, "https" );

    Map<String, String> path = oauth( "prod" );
    path.put( "databricks.profiles.prod.host", "https://dbc.cloud.databricks.com/api/2.1" );
    assertRejected( path, "https" );

    Map<String, String> noClient = oauth( "prod" );
    noClient.remove( "databricks.profiles.prod.clientId" );
    assertRejected( noClient, "clientId" );

    Map<String, String> noRef = oauth( "prod" );
    noRef.remove( "databricks.profiles.prod.secretRef" );
    assertRejected( noRef, "secretRef" );

    Map<String, String> badType = oauth( "prod" );
    badType.put( "databricks.profiles.prod.authType", "BASIC" );
    assertRejected( badType, "authType" );

    Map<String, String> unknown = oauth( "prod" );
    unknown.put( "databricks.profiles.prod.proxy", "x" );
    assertRejected( unknown, "databricks.profiles.prod.proxy" );

    assertRejected( oauth( "bad name" ), "profile name" );
  }

  @Test
  public void anUnknownProfileNamesTheConfiguredOnesOnly() {
    DatabricksProfileRegistry registry = DatabricksProfileRegistry.fromProperties( oauth( "prod" ) );
    try {
      registry.require( "nope" );
      fail( "expected rejection" );
    } catch ( IllegalArgumentException e ) {
      assertTrue( e.getMessage(), e.getMessage().contains( "nope" ) );
      assertTrue( e.getMessage(), e.getMessage().contains( "prod" ) );
      assertFalse( e.getMessage(), e.getMessage().contains( "cloud.databricks.com" ) );
    }
    assertFalse( registry.find( null ).isPresent() );
  }

  @Test
  public void toStringShowsNoCredential() throws Exception {
    DatabricksProfile profile = DatabricksProfileRegistry.fromProperties( oauth( "prod" ) ).require( "prod" );
    String text = profile.toString();
    assertTrue( text, text.contains( "env:DBX_PROD_SECRET" ) ); // the reference is not a secret
    Path file = tmp.newFile( "token" ).toPath();
    Files.writeString( file, SECRET + "\n" );
    Secret secret = SecretReference.parse( "file:" + file ).resolve();
    assertEquals( SECRET, secret.reveal() );
    assertFalse( secret.toString().contains( SECRET ) );
    assertFalse( ( "value=" + secret ).contains( SECRET ) );
  }

  @Test
  public void resolvesFromAnEnvironmentVariableAtUseTime() {
    Map<String, String> env = new HashMap<>();
    SecretReference ref = SecretReference.parse( "env:MY_TOKEN", env::get );
    try {
      ref.resolve();
      fail( "expected a missing variable to fail" );
    } catch ( IllegalStateException e ) {
      assertTrue( e.getMessage(), e.getMessage().contains( "env:MY_TOKEN" ) );
    }
    env.put( "MY_TOKEN", SECRET );
    assertEquals( SECRET, ref.resolve().reveal() );
    env.put( "MY_TOKEN", "rotated" ); // a rotated value is picked up without a restart
    assertEquals( "rotated", ref.resolve().reveal() );
  }

  @Test
  public void aMissingOrEmptyFileFailsWithoutLeakingContent() throws Exception {
    Path empty = tmp.newFile( "empty" ).toPath();
    for ( String ref : new String[] { "file:" + empty, "file:" + tmp.getRoot() + "/missing" } ) {
      try {
        SecretReference.parse( ref ).resolve();
        fail( "expected failure for " + ref );
      } catch ( IllegalStateException e ) {
        assertTrue( e.getMessage(), e.getMessage().contains( ref ) );
        assertNull( e.getCause() );
      }
    }
  }
}
