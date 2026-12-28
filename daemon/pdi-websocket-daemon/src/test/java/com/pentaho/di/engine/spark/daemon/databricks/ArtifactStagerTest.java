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

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** The artifact stager against a local fake Files API (the answers seen on a real volume, 2026-12-27). */
public class ArtifactStagerTest {
  private static final String ROOT = "/Volumes/workspace/pdi/artifacts";
  private static final long MIB = 1024 * 1024;

  @Rule public TemporaryFolder temp = new TemporaryFolder();

  private HttpServer server;
  private URI host;
  private final HttpClient http = HttpClient.newHttpClient();
  /** The fake volume: file path to content, and file or folder path to last-modified millis. */
  private final Map<String, byte[]> files = new ConcurrentHashMap<>();
  private final Map<String, Long> folders = new ConcurrentHashMap<>();
  private final Map<String, Long> modified = new ConcurrentHashMap<>();
  private final List<String> requests = new ArrayList<>();
  private final List<String> authorizations = new ArrayList<>();
  private long serverNow = Instant.parse( "2026-12-28T10:00:00Z" ).toEpochMilli();
  private int failNextPuts;

  @Before
  public void start() throws IOException {
    server = HttpServer.create( new InetSocketAddress( "127.0.0.1", 0 ), 0 );
    server.createContext( "/", this::handle );
    server.start();
    host = URI.create( "http://127.0.0.1:" + server.getAddress().getPort() );
  }

  @After
  public void stop() {
    server.stop( 0 );
  }

  private synchronized void handle( HttpExchange exchange ) throws IOException {
    String method = exchange.getRequestMethod();
    String rawPath = exchange.getRequestURI().getPath();
    requests.add( method + " " + rawPath );
    authorizations.add( exchange.getRequestHeaders().getFirst( "Authorization" ) );
    byte[] body = exchange.getRequestBody().readAllBytes();
    if ( rawPath.startsWith( "/api/2.0/fs/files/" ) ) {
      String path = rawPath.substring( "/api/2.0/fs/files".length() );
      switch ( method ) {
        case "HEAD":
          if ( !files.containsKey( path ) ) {
            respond( exchange, 404, "" );
          } else {
            exchange.getResponseHeaders().set( "Content-Length", Integer.toString( files.get( path ).length ) );
            exchange.sendResponseHeaders( 200, -1 );
            exchange.close();
          }
          return;
        case "PUT":
          if ( failNextPuts > 0 ) {
            failNextPuts--;
            respond( exchange, 503, "{\"error_code\":\"TEMPORARILY_UNAVAILABLE\",\"message\":\"try again\"}" );
            return;
          }
          if ( !folders.containsKey( parent( path ) ) ) {
            respond( exchange, 404, "{\"error_code\":\"NOT_FOUND\",\"message\":\"The parent folder is missing\"}" );
            return;
          }
          files.put( path, body );
          modified.put( path, serverNow );
          respond( exchange, 204, "" );
          return;
        case "DELETE":
          files.remove( path );
          respond( exchange, 204, "" );
          return;
        default:
          respond( exchange, 405, "" );
          return;
      }
    }
    if ( rawPath.startsWith( "/api/2.0/fs/directories/" ) ) {
      String path = rawPath.substring( "/api/2.0/fs/directories".length() );
      switch ( method ) {
        case "PUT":
          for ( String p = path; p.length() > ROOT.length(); p = parent( p ) ) {
            folders.putIfAbsent( p, serverNow );
          }
          respond( exchange, 204, "" );
          return;
        case "GET":
          if ( !folders.containsKey( path ) && !path.equals( ROOT ) ) {
            respond( exchange, 404, "{\"error_code\":\"NOT_FOUND\",\"message\":\"Not found\"}" );
            return;
          }
          respond( exchange, 200, listing( path ) );
          return;
        case "DELETE":
          String prefix = path + "/";
          if ( files.keySet().stream().anyMatch( f -> f.startsWith( prefix ) )
            || folders.keySet().stream().anyMatch( f -> f.startsWith( prefix ) ) ) {
            respond( exchange, 409, "{\"error_code\":\"DIRECTORY_NOT_EMPTY\",\"message\":\"not empty\"}" );
            return;
          }
          folders.remove( path );
          respond( exchange, 204, "" );
          return;
        default:
          respond( exchange, 405, "" );
          return;
      }
    }
    respond( exchange, 404, "" );
  }

  private String listing( String dir ) {
    StringBuilder json = new StringBuilder( "{\"contents\":[" );
    String prefix = dir + "/";
    TreeMap<String, String> entries = new TreeMap<>();
    files.forEach( ( p, c ) -> {
      if ( p.startsWith( prefix ) && p.indexOf( '/', prefix.length() ) < 0 ) {
        entries.put( p, "{\"path\":\"" + p + "\",\"is_directory\":false,\"file_size\":" + c.length
          + ",\"last_modified\":" + modified.get( p ) + ",\"name\":\"" + p.substring( prefix.length() ) + "\"}" );
      }
    } );
    folders.forEach( ( p, t ) -> {
      if ( p.startsWith( prefix ) && p.indexOf( '/', prefix.length() ) < 0 ) {
        entries.put( p, "{\"path\":\"" + p + "/\",\"is_directory\":true,\"name\":\"" + p.substring( prefix.length() )
          + "\"}" );
      }
    } );
    if ( entries.isEmpty() ) {
      return "{}"; // what a real volume answers for an empty folder
    }
    json.append( String.join( ",", entries.values() ) ).append( "]}" );
    return json.toString();
  }

  private static String parent( String path ) {
    return path.substring( 0, path.lastIndexOf( '/' ) );
  }

  private static void respond( HttpExchange exchange, int status, String body ) throws IOException {
    byte[] bytes = body.getBytes( StandardCharsets.UTF_8 );
    exchange.sendResponseHeaders( status, bytes.length == 0 ? -1 : bytes.length );
    if ( bytes.length > 0 ) {
      try ( OutputStream out = exchange.getResponseBody() ) {
        out.write( bytes );
      }
    }
    exchange.close();
  }

  private ArtifactStager stager( long partBytes ) {
    DatabricksAuth auth = new DatabricksAuth.Pat(
      SecretReference.parse( "env:T", Map.of( "T", "dapi-test" )::get ) );
    Clock clock = new Clock() {
      @Override public ZoneOffset getZone() {
        return ZoneOffset.UTC;
      }

      @Override public Clock withZone( ZoneId zone ) {
        return this;
      }

      @Override public Instant instant() {
        return Instant.ofEpochMilli( serverNow );
      }
    };
    return new ArtifactStager( new DatabricksHttp( host, auth, http, Duration.ofSeconds( 30 ) ), ROOT, partBytes,
      clock );
  }

  /** A driver bundle: lib jars, plugins, and a nested executor zip; entries written with the given timestamp. */
  private Path bundle( String name, Map<String, byte[]> plugins, long time ) throws IOException {
    Map<String, byte[]> executor = new LinkedHashMap<>();
    executor.put( "lib/kettle-engine.jar", "engine".getBytes( StandardCharsets.UTF_8 ) );
    executor.putAll( plugins );
    Map<String, byte[]> outer = new LinkedHashMap<>();
    outer.put( "data-integration/lib/kettle-core.jar", "core".getBytes( StandardCharsets.UTF_8 ) );
    byte[] noise = new byte[ (int) ( 2 * MIB + MIB / 2 ) ]; // stored, so the bundle spans three 1 MiB parts
    new Random( 7 ).nextBytes( noise );
    outer.put( "data-integration/lib/big.bin", noise );
    plugins.forEach( ( k, v ) -> outer.put( "data-integration/" + k, v ) );
    outer.put( "pdi-spark-executor.zip", zip( executor, time ) );
    Path file = temp.getRoot().toPath().resolve( name );
    Files.write( file, zip( outer, time ) );
    return file;
  }

  private Path driverJar( String name, long time ) throws IOException {
    Path file = temp.getRoot().toPath().resolve( name );
    Files.write( file, zip( Map.of( "com/pentaho/di/engine/spark/driver/SparkWebSocketMain.class",
      "main".getBytes( StandardCharsets.UTF_8 ) ), time ) );
    return file;
  }

  private static byte[] zip( Map<String, byte[]> entries, long time ) throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try ( ZipOutputStream out = new ZipOutputStream( bytes ) ) {
      for ( Map.Entry<String, byte[]> e : entries.entrySet() ) {
        ZipEntry entry = new ZipEntry( e.getKey() );
        entry.setLastModifiedTime( FileTime.fromMillis( time ) );
        out.putNextEntry( entry );
        out.write( e.getValue() );
        out.closeEntry();
      }
    }
    return bytes.toByteArray();
  }

  private static Map<String, byte[]> plugins( String... names ) {
    Map<String, byte[]> plugins = new LinkedHashMap<>();
    for ( String n : names ) {
      plugins.put( "plugins/" + n + "/" + n + ".jar", n.getBytes( StandardCharsets.UTF_8 ) );
    }
    return plugins;
  }

  private List<String> puts() {
    return requests.stream().filter( r -> r.startsWith( "PUT /api/2.0/fs/files" ) ).collect( Collectors.toList() );
  }

  @Test
  public void theFirstRunUploadsThePartsChecksumInitScriptJarAndReadyLast() throws Exception {
    Path bundle = bundle( "b.zip", plugins( "kafka" ), 1_000_000L );
    Path jar = driverJar( "d.jar", 1_000_000L );
    ArtifactStager.StagedBundle staged = stager( MIB ).stage( bundle, jar );

    String dir = ROOT + "/bundles/" + staged.getKey();
    assertEquals( dir, staged.getDirectory() );
    assertEquals( 16, staged.getKey().length() );
    assertEquals( dir + "/pdi-init.sh", staged.getInitScript() );
    assertEquals( dir + "/pdi-spark-driver.jar", staged.getDriverJar() );
    List<String> puts = puts();
    assertEquals( List.of(
      "PUT /api/2.0/fs/files" + dir + "/pdi-spark-driver.zip.part-0000",
      "PUT /api/2.0/fs/files" + dir + "/pdi-spark-driver.zip.part-0001",
      "PUT /api/2.0/fs/files" + dir + "/pdi-spark-driver.zip.part-0002",
      "PUT /api/2.0/fs/files" + dir + "/bundle.sha256",
      "PUT /api/2.0/fs/files" + dir + "/pdi-init.sh",
      "PUT /api/2.0/fs/files" + dir + "/pdi-spark-driver.jar",
      "PUT /api/2.0/fs/files" + dir + "/READY" ), puts );
    assertEquals( 7, staged.getUploadedFiles() );

    ByteArrayOutputStream joined = new ByteArrayOutputStream();
    for ( int i = 0; i < 3; i++ ) {
      joined.write( files.get( dir + "/" + ArtifactStager.partName( i ) ) );
    }
    byte[] original = Files.readAllBytes( bundle );
    assertArrayEquals( original, joined.toByteArray() );
    assertEquals( MIB, files.get( dir + "/pdi-spark-driver.zip.part-0000" ).length );
    assertEquals( HexFormat.of().formatHex( MessageDigest.getInstance( "SHA-256" ).digest( original ) ),
      new String( files.get( dir + "/bundle.sha256" ), StandardCharsets.US_ASCII ) );
    assertArrayEquals( Files.readAllBytes( jar ), files.get( dir + "/pdi-spark-driver.jar" ) );
    String init = new String( files.get( dir + "/pdi-init.sh" ), StandardCharsets.UTF_8 );
    assertTrue( init, init.startsWith( "#!/bin/bash\n" ) );
    assertTrue( init, init.contains( "V='" + dir + "'\n" ) );
    assertTrue( init, init.contains( "cat \"$V\"/pdi-spark-driver.zip.part-* > /tmp/pdi-spark-driver.zip" ) );
    assertTrue( authorizations.stream().allMatch( "Bearer dapi-test"::equals ) );
  }

  @Test
  public void aSecondRunWithTheSameContentUploadsNothing() throws IOException {
    Path bundle = bundle( "b.zip", plugins( "kafka" ), 1_000_000L );
    Path jar = driverJar( "d.jar", 1_000_000L );
    ArtifactStager.StagedBundle first = stager( MIB ).stage( bundle, jar );
    requests.clear();

    ArtifactStager.StagedBundle second = stager( MIB ).stage( bundle, jar );
    assertEquals( first.getKey(), second.getKey() );
    assertEquals( 0, second.getUploadedFiles() );
    assertEquals( 0, second.getUploadedBytes() );
    assertEquals( List.of( "HEAD /api/2.0/fs/files" + first.getDirectory() + "/READY" ), requests );
  }

  @Test
  public void theSameContentZippedAgainLaterHasTheSameKey() throws IOException {
    String a = ArtifactStager.contentKey( bundle( "a.zip", plugins( "kafka" ), 1_000_000L ),
      driverJar( "a.jar", 1_000_000L ) );
    String b = ArtifactStager.contentKey( bundle( "b.zip", plugins( "kafka" ), 9_000_000_000L ),
      driverJar( "b.jar", 9_000_000_000L ) );
    assertEquals( a, b );
  }

  @Test
  public void aChangedPluginSetOrDriverProducesANewBundle() throws IOException {
    Path jar = driverJar( "d.jar", 1_000_000L );
    String kafka = ArtifactStager.contentKey( bundle( "a.zip", plugins( "kafka" ), 1_000_000L ), jar );
    String kafkaAndS3 = ArtifactStager.contentKey( bundle( "b.zip", plugins( "kafka", "s3-vfs" ), 1_000_000L ), jar );
    assertNotEquals( kafka, kafkaAndS3 );

    Path otherJar = temp.getRoot().toPath().resolve( "other.jar" );
    Files.write( otherJar, zip( Map.of( "com/pentaho/di/engine/spark/driver/SparkWebSocketMain.class",
      "main v2".getBytes( StandardCharsets.UTF_8 ) ), 1_000_000L ) );
    assertNotEquals( kafka, ArtifactStager.contentKey( bundle( "c.zip", plugins( "kafka" ), 1_000_000L ), otherJar ) );

    ArtifactStager stager = stager( MIB );
    ArtifactStager.StagedBundle first = stager.stage( bundle( "a.zip", plugins( "kafka" ), 1_000_000L ), jar );
    ArtifactStager.StagedBundle second = stager.stage( bundle( "b.zip", plugins( "kafka", "s3-vfs" ), 1_000_000L ), jar );
    assertNotEquals( first.getDirectory(), second.getDirectory() );
    assertEquals( 7, second.getUploadedFiles() );
  }

  @Test
  public void anInterruptedUploadResumesAndKeepsPartsOfTheRightSize() throws IOException {
    Path bundle = bundle( "b.zip", plugins( "kafka" ), 1_000_000L );
    Path jar = driverJar( "d.jar", 1_000_000L );
    String dir = ROOT + "/bundles/" + ArtifactStager.contentKey( bundle, jar );
    folders.put( dir, serverNow );
    folders.put( ROOT + "/bundles", serverNow );
    files.put( dir + "/" + ArtifactStager.partName( 0 ), new byte[ (int) MIB ] ); // complete
    files.put( dir + "/" + ArtifactStager.partName( 1 ), new byte[ 1000 ] );       // cut off
    modified.put( dir + "/" + ArtifactStager.partName( 0 ), serverNow );
    modified.put( dir + "/" + ArtifactStager.partName( 1 ), serverNow );

    ArtifactStager.StagedBundle staged = stager( MIB ).stage( bundle, jar );
    assertFalse( puts().contains( "PUT /api/2.0/fs/files" + dir + "/pdi-spark-driver.zip.part-0000" ) );
    assertTrue( puts().contains( "PUT /api/2.0/fs/files" + dir + "/pdi-spark-driver.zip.part-0001" ) );
    assertEquals( 6, staged.getUploadedFiles() );
    assertEquals( MIB, files.get( dir + "/" + ArtifactStager.partName( 1 ) ).length );
  }

  @Test
  public void aFailedUploadIsTriedAgain() throws IOException {
    failNextPuts = 2;
    ArtifactStager.StagedBundle staged = stager( MIB ).stage( bundle( "b.zip", plugins( "kafka" ), 1_000_000L ),
      driverJar( "d.jar", 1_000_000L ) );
    assertTrue( files.containsKey( staged.getDirectory() + "/READY" ) );
    assertEquals( 9, puts().size() );
  }

  @Test
  public void anUploadThatKeepsFailingNamesTheFileAndTheError() throws IOException {
    failNextPuts = 3;
    try {
      stager( MIB ).stage( bundle( "b.zip", plugins( "kafka" ), 1_000_000L ), driverJar( "d.jar", 1_000_000L ) );
      fail( "expected an error" );
    } catch ( IOException e ) {
      assertTrue( e.getMessage(), e.getMessage().startsWith( "Upload of " + ROOT + "/bundles/" ) );
      assertTrue( e.getMessage(), e.getMessage().contains( "/pdi-spark-driver.zip.part-0000 failed after 3 tries" ) );
      assertTrue( e.getMessage(), e.getMessage().contains( "HTTP 503 TEMPORARILY_UNAVAILABLE: try again" ) );
      assertFalse( e.getMessage().contains( "dapi-test" ) );
    }
  }

  @Test
  public void staleBundlesAreRemovedByAgeButNotTheCurrentOneOrRecentOnes() throws IOException {
    ArtifactStager stager = stager( MIB );
    Path jar = driverJar( "d.jar", 1_000_000L );
    ArtifactStager.StagedBundle old = stager.stage( bundle( "a.zip", plugins( "kafka" ), 1_000_000L ), jar );
    // an unfinished upload of the same age: no READY
    String unfinished = ROOT + "/bundles/00000000deadbeef";
    folders.put( unfinished, serverNow );
    files.put( unfinished + "/" + ArtifactStager.partName( 0 ), new byte[ 10 ] );
    modified.put( unfinished + "/" + ArtifactStager.partName( 0 ), serverNow );
    serverNow += Duration.ofDays( 10 ).toMillis();
    ArtifactStager.StagedBundle recent = stager.stage( bundle( "b.zip", plugins( "kafka", "s3-vfs" ), 1_000_000L ),
      jar );
    serverNow += Duration.ofDays( 1 ).toMillis();
    ArtifactStager.StagedBundle current = stager.stage( bundle( "c.zip", plugins( "s3-vfs" ), 1_000_000L ), jar );
    serverNow -= Duration.ofDays( 1 ).toMillis(); // the current one is new but is kept by key anyway
    files.keySet().stream().filter( f -> f.startsWith( current.getDirectory() ) )
      .forEach( f -> modified.put( f, 0L ) );

    List<String> removed = stager.removeStale( current.getKey(), Duration.ofDays( 7 ) );
    assertEquals( List.of( old.getKey(), "00000000deadbeef" ).stream().sorted().collect( Collectors.toList() ),
      removed.stream().sorted().collect( Collectors.toList() ) );
    assertTrue( files.keySet().stream().noneMatch( f -> f.startsWith( old.getDirectory() + "/" ) ) );
    assertFalse( folders.containsKey( old.getDirectory() ) );
    assertFalse( folders.containsKey( unfinished ) );
    assertTrue( files.containsKey( recent.getDirectory() + "/READY" ) );
    assertTrue( files.containsKey( current.getDirectory() + "/READY" ) );
  }

  @Test
  public void removingStaleBundlesWithNoBundlesFolderDoesNothing() throws IOException {
    assertEquals( List.of(), stager( MIB ).removeStale( "x", Duration.ofDays( 7 ) ) );
  }

  @Test
  public void theRootMustBeAVolumeFolderAndThePartSizeWithinTheFilesApiLimit() {
    for ( String bad : new String[] { "/tmp/pdi", "/Volumes/main/pdi", "/Volumes/main/pdi/a b", "dbfs:/Volumes/a/b/c",
      "/Volumes/a/b/c/../d", null } ) {
      try {
        new ArtifactStager( host, new DatabricksAuth.Pat( SecretReference.parse( "env:T", Map.of( "T", "t" )::get ) ),
          http, bad, MIB );
        fail( "accepted " + bad );
      } catch ( IllegalArgumentException expected ) {
        // refused
      }
    }
    new ArtifactStager( host, new DatabricksAuth.Pat( SecretReference.parse( "env:T", Map.of( "T", "t" )::get ) ),
      http, "/Volumes/main/pdi/artifacts/prod/", MIB );
    for ( long size : new long[] { MIB - 1, ArtifactStager.MAX_FILE_BYTES + 1 } ) {
      try {
        stager( size );
        fail( "accepted part size " + size );
      } catch ( IllegalArgumentException expected ) {
        // refused
      }
    }
  }
}
