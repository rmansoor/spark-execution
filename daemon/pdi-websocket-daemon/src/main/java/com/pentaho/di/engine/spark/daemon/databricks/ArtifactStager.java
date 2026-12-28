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

import com.fasterxml.jackson.databind.JsonNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.zip.CRC32;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipInputStream;

/**
 * Puts the PDI driver bundle on a Unity Catalog volume once (CWDI-293, design 6.4), through the Files API.
 * <p>
 * Layout, under the volume folder the administrator gives the daemon:
 * <pre>
 * &lt;root&gt;/bundles/&lt;key&gt;/pdi-spark-driver.zip.part-0000 ...   the bundle in parts (resumable on a slow uplink)
 * &lt;root&gt;/bundles/&lt;key&gt;/bundle.sha256                       SHA-256 of the whole bundle, checked on the node
 * &lt;root&gt;/bundles/&lt;key&gt;/pdi-spark-driver.jar                 the driver app, a task library
 * &lt;root&gt;/bundles/&lt;key&gt;/pdi-init.sh                          cluster init script: joins, checks and unpacks
 * &lt;root&gt;/bundles/&lt;key&gt;/READY                                written last: the folder is complete
 * </pre>
 * The key is a content hash over the entries of the bundle and the driver jar (names, sizes and CRCs, also inside
 * nested zips such as the executor assembly), so it changes with the Kettle version, the plugin set or the driver
 * app, and does not change when the same content is zipped again. A folder with READY is used as it is: nothing is
 * uploaded. Without READY, files already there with the right size are kept and the others are uploaded.
 * <p>
 * Limits checked before any upload: a file sent through the Files API is at most 5 GiB, so parts and the driver
 * jar must fit; part names have four digits, so at most 10,000 parts.
 */
public class ArtifactStager {
  private static final Logger LOG = LoggerFactory.getLogger( ArtifactStager.class );
  static final long MAX_FILE_BYTES = 5L * 1024 * 1024 * 1024;
  static final long DEFAULT_PART_BYTES = 50L * 1024 * 1024;
  static final int MAX_PARTS = 10_000;
  static final String BUNDLE_NAME = "pdi-spark-driver.zip";
  static final String DRIVER_JAR = "pdi-spark-driver.jar";
  static final String INIT_SCRIPT = "pdi-init.sh";
  static final String CHECKSUM = "bundle.sha256";
  static final String READY = "READY";
  /** Changes when the layout or the init script changes, so old folders are not reused by a newer daemon. */
  static final String LAYOUT = "pdi-databricks-bundle/1";
  private static final Pattern VOLUME_ROOT =
    Pattern.compile( "/Volumes/[A-Za-z0-9_-]+/[A-Za-z0-9_-]+/[A-Za-z0-9_-]+(/[A-Za-z0-9_.-]+)*" );
  private static final Duration UPLOAD_TIMEOUT = Duration.ofMinutes( 30 );
  private static final int TRIES = 3;

  private final DatabricksHttp rest;
  private final String root;
  private final long partBytes;
  private final Clock clock;

  public ArtifactStager( URI host, DatabricksAuth auth, HttpClient http, String volumeRoot, long partBytes ) {
    this( new DatabricksHttp( host, auth, http, UPLOAD_TIMEOUT ), volumeRoot, partBytes, Clock.systemUTC() );
  }

  ArtifactStager( DatabricksHttp rest, String volumeRoot, long partBytes, Clock clock ) {
    String trimmed = volumeRoot == null ? "" : volumeRoot.trim().replaceAll( "/+$", "" );
    if ( !VOLUME_ROOT.matcher( trimmed ).matches() || trimmed.contains( "/./" ) || trimmed.contains( "/../" )
      || trimmed.endsWith( "/." ) || trimmed.endsWith( "/.." ) ) {
      throw new IllegalArgumentException( "Not a Unity Catalog volume folder: " + volumeRoot
        + " (expected /Volumes/<catalog>/<schema>/<volume>[/folder])" );
    }
    if ( partBytes < 1024 * 1024 || partBytes > MAX_FILE_BYTES ) {
      throw new IllegalArgumentException( "Part size must be between 1 MiB and 5 GiB: " + partBytes );
    }
    this.rest = rest;
    this.root = trimmed;
    this.partBytes = partBytes;
    this.clock = clock;
  }

  /** Where a staged bundle is, and what this call uploaded. */
  public static final class StagedBundle {
    private final String key;
    private final String directory;
    private final int uploadedFiles;
    private final long uploadedBytes;

    StagedBundle( String key, String directory, int uploadedFiles, long uploadedBytes ) {
      this.key = key;
      this.directory = directory;
      this.uploadedFiles = uploadedFiles;
      this.uploadedBytes = uploadedBytes;
    }

    public String getKey() {
      return key;
    }

    public String getDirectory() {
      return directory;
    }

    /** The cluster init script (a volume path for {@code init_scripts}). */
    public String getInitScript() {
      return directory + "/" + INIT_SCRIPT;
    }

    /** The driver app (a volume path for the task's {@code libraries}). */
    public String getDriverJar() {
      return directory + "/" + DRIVER_JAR;
    }

    public int getUploadedFiles() {
      return uploadedFiles;
    }

    public long getUploadedBytes() {
      return uploadedBytes;
    }
  }

  /** Stages the bundle and the driver jar, uploading only what the volume does not have yet. */
  public StagedBundle stage( Path bundleZip, Path driverJar ) throws IOException {
    long bundleSize = Files.size( bundleZip );
    long jarSize = Files.size( driverJar );
    if ( jarSize > MAX_FILE_BYTES ) {
      throw new IOException( "The driver jar " + driverJar + " is " + jarSize + " bytes; the Files API takes 5 GiB" );
    }
    int parts = (int) Math.max( 1, ( bundleSize + partBytes - 1 ) / partBytes );
    if ( ( bundleSize + partBytes - 1 ) / partBytes > MAX_PARTS ) {
      throw new IOException( "The bundle " + bundleZip + " needs more than " + MAX_PARTS + " parts of " + partBytes
        + " bytes; use larger parts" );
    }
    String key = contentKey( bundleZip, driverJar );
    String dir = root + "/bundles/" + key;
    if ( exists( dir + "/" + READY ) >= 0 ) {
      LOG.info( "Databricks bundle {} is already staged in {}", key, dir );
      return new StagedBundle( key, dir, 0, 0 );
    }
    LOG.info( "Staging Databricks bundle {} ({} bytes in {} parts) in {}", key, bundleSize, parts, dir );
    rest.send( rest.at( api( "/api/2.0/fs/directories", dir ) ).PUT( HttpRequest.BodyPublishers.noBody() ) );
    int files = 0;
    long bytes = 0;
    for ( int i = 0; i < parts; i++ ) {
      long offset = i * partBytes;
      long length = Math.min( partBytes, bundleSize - offset );
      if ( putIfMissing( dir + "/" + partName( i ), bundleZip, offset, length ) ) {
        files++;
        bytes += length;
      }
    }
    String sha = sha256( bundleZip );
    Map<String, byte[]> small = new LinkedHashMap<>();
    small.put( CHECKSUM, sha.getBytes( StandardCharsets.US_ASCII ) );
    small.put( INIT_SCRIPT, initScript( dir ).getBytes( StandardCharsets.UTF_8 ) );
    for ( Map.Entry<String, byte[]> file : small.entrySet() ) {
      putBytes( dir + "/" + file.getKey(), file.getValue() );
      files++;
      bytes += file.getValue().length;
    }
    if ( putIfMissing( dir + "/" + DRIVER_JAR, driverJar, 0, jarSize ) ) {
      files++;
      bytes += jarSize;
    }
    byte[] ready = ( LAYOUT + "\n" + key + "\n" + clock.instant() + "\n" ).getBytes( StandardCharsets.UTF_8 );
    putBytes( dir + "/" + READY, ready );
    LOG.info( "Databricks bundle {} staged: {} files, {} bytes uploaded", key, files + 1, bytes + ready.length );
    return new StagedBundle( key, dir, files + 1, bytes + ready.length );
  }

  /**
   * Deletes bundle folders other than {@code keepKey} whose READY file (or, for an unfinished upload, newest file)
   * is older than {@code maxAge}. Returns the keys it removed. A run that still uses an old bundle needs it only
   * while its cluster starts, so the age should be well above the longest cluster start. Ages use the volume's
   * last-modified times (whole seconds, server clock) against the daemon's clock.
   */
  public List<String> removeStale( String keepKey, Duration maxAge ) throws IOException {
    long cutoff = clock.millis() - maxAge.toMillis();
    List<String> removed = new ArrayList<>();
    for ( JsonNode bundle : list( root + "/bundles" ) ) {
      String name = bundle.path( "name" ).asText( "" );
      if ( !bundle.path( "is_directory" ).asBoolean() || name.equals( keepKey ) || name.isEmpty() ) {
        continue;
      }
      String dir = root + "/bundles/" + name;
      List<JsonNode> contents = list( dir );
      long newest = 0;
      Long readyAt = null;
      for ( JsonNode file : contents ) {
        long modified = file.path( "last_modified" ).asLong( 0 );
        newest = Math.max( newest, modified );
        if ( READY.equals( file.path( "name" ).asText() ) ) {
          readyAt = modified;
        }
      }
      long age = readyAt != null ? readyAt : newest;
      if ( age < cutoff ) {
        deleteTree( dir, contents );
        removed.add( name );
        LOG.info( "Removed stale Databricks bundle {}", dir );
      }
    }
    return removed;
  }

  /** The bundle folder's name: the first 16 hex digits of a SHA-256 over the content of both archives. */
  static String contentKey( Path bundleZip, Path driverJar ) throws IOException {
    MessageDigest digest = sha256Digest();
    digest.update( ( LAYOUT + "\n" ).getBytes( StandardCharsets.UTF_8 ) );
    for ( Path archive : List.of( bundleZip, driverJar ) ) {
      digest.update( ( "archive\n" ).getBytes( StandardCharsets.UTF_8 ) );
      try ( ZipFile zip = new ZipFile( archive.toFile() ) ) {
        List<ZipEntry> entries = new ArrayList<>( Collections.list( zip.entries() ) );
        entries.sort( ( a, b ) -> a.getName().compareTo( b.getName() ) );
        for ( ZipEntry entry : entries ) {
          if ( entry.isDirectory() ) {
            continue;
          }
          if ( entry.getName().toLowerCase( java.util.Locale.ROOT ).endsWith( ".zip" ) ) {
            try ( InputStream nested = zip.getInputStream( entry ) ) {
              digest.update( ( "zip " + entry.getName() + "\n" + nestedEntries( nested ) ).getBytes(
                StandardCharsets.UTF_8 ) );
            }
          } else {
            digest.update( ( entry.getName() + " " + entry.getSize() + " " + Long.toHexString( entry.getCrc() )
              + "\n" ).getBytes( StandardCharsets.UTF_8 ) );
          }
        }
      }
    }
    return HexFormat.of().formatHex( digest.digest() ).substring( 0, 16 );
  }

  private static String nestedEntries( InputStream in ) throws IOException {
    TreeMap<String, String> lines = new TreeMap<>();
    ZipInputStream zip = new ZipInputStream( in );
    byte[] buffer = new byte[ 64 * 1024 ];
    for ( ZipEntry entry = zip.getNextEntry(); entry != null; entry = zip.getNextEntry() ) {
      if ( entry.isDirectory() ) {
        continue;
      }
      CRC32 crc = new CRC32();
      long size = 0;
      for ( int n = zip.read( buffer ); n > 0; n = zip.read( buffer ) ) {
        crc.update( buffer, 0, n );
        size += n;
      }
      lines.put( entry.getName(), "  " + entry.getName() + " " + size + " " + Long.toHexString( crc.getValue() ) );
    }
    return String.join( "\n", lines.values() ) + "\n";
  }

  /** The init script for a bundle folder: the same steps as the S1 kit's pdi-init.sh. */
  static String initScript( String dir ) {
    return """
      #!/bin/bash
      # Databricks cluster init script (Kettle on Spark), written by the PDI Spark daemon: joins the PDI driver
      # bundle's parts from the Unity Catalog volume, checks its SHA-256 and unpacks it on every node, so driver and
      # executors have the same PDI folder.
      set -euo pipefail
      V='%s'
      D=/databricks/pdi
      mkdir -p "$D"
      cat "$V"/%s.part-* > /tmp/%s
      want=$(cat "$V/%s")
      have=$(sha256sum /tmp/%s | cut -d' ' -f1)
      [ "$want" = "$have" ] || { echo "PDI bundle checksum mismatch: want $want, have $have" >&2; exit 1; }
      python3 -m zipfile -e /tmp/%s "$D"
      python3 -m zipfile -e "$D/pdi-spark-executor.zip" "$D/pdi-spark-executor"
      rm -f /tmp/%s "$D/pdi-spark-executor.zip"
      echo "PDI bundle unpacked in $D: $(ls "$D/data-integration/lib" | wc -l) jars in lib/"
      """.formatted( dir, BUNDLE_NAME, BUNDLE_NAME, CHECKSUM, BUNDLE_NAME, BUNDLE_NAME, BUNDLE_NAME );
  }

  static String partName( int index ) {
    return String.format( "%s.part-%04d", BUNDLE_NAME, index );
  }

  /** The file's size on the volume, or -1 when it is not there. */
  private long exists( String path ) throws IOException {
    HttpResponse<String> response = rest.sendAllowing(
      rest.at( api( "/api/2.0/fs/files", path ) ).method( "HEAD", HttpRequest.BodyPublishers.noBody() ), 404 );
    if ( response.statusCode() == 404 ) {
      return -1;
    }
    return response.headers().firstValueAsLong( "content-length" ).orElse( -1 );
  }

  /** Uploads a slice of a local file unless the volume has a file of that size there. True when it uploaded. */
  private boolean putIfMissing( String path, Path source, long offset, long length ) throws IOException {
    if ( exists( path ) == length ) {
      return false;
    }
    retry( path, () -> rest.send( rest.at( api( "/api/2.0/fs/files", path ) + "?overwrite=true" )
      .header( "Content-Type", "application/octet-stream" )
      .PUT( HttpRequest.BodyPublishers.fromPublisher( HttpRequest.BodyPublishers.ofInputStream(
        () -> slice( source, offset, length ) ), length ) ) ) );
    return true;
  }

  private void putBytes( String path, byte[] content ) throws IOException {
    retry( path, () -> rest.send( rest.at( api( "/api/2.0/fs/files", path ) + "?overwrite=true" )
      .header( "Content-Type", "application/octet-stream" ).PUT( HttpRequest.BodyPublishers.ofByteArray( content ) ) ) );
  }

  private interface Call {
    void run() throws IOException;
  }

  private static void retry( String path, Call call ) throws IOException {
    for ( int attempt = 1; ; attempt++ ) {
      try {
        call.run();
        return;
      } catch ( IOException e ) {
        if ( attempt >= TRIES ) {
          throw new IOException( "Upload of " + path + " failed after " + TRIES + " tries: " + e.getMessage(), e );
        }
        LOG.warn( "Upload of {} failed (try {} of {}): {}", path, attempt, TRIES, e.getMessage() );
      }
    }
  }

  /** A folder's entries, all pages; empty when the folder is not there. */
  private List<JsonNode> list( String dir ) throws IOException {
    List<JsonNode> entries = new ArrayList<>();
    String token = null;
    do {
      String query = token == null ? "" : "?page_token=" + URLEncoder.encode( token, StandardCharsets.UTF_8 );
      HttpResponse<String> response = rest.sendAllowing( rest.at( api( "/api/2.0/fs/directories", dir ) + query )
        .GET(), 404 );
      if ( response.statusCode() == 404 ) {
        return entries;
      }
      JsonNode page = DatabricksHttp.JSON.readTree( response.body() );
      page.path( "contents" ).forEach( entries::add );
      token = page.path( "next_page_token" ).asText( null );
    } while ( token != null && !token.isEmpty() );
    return entries;
  }

  private void deleteTree( String dir, List<JsonNode> contents ) throws IOException {
    for ( JsonNode entry : contents ) {
      String child = dir + "/" + entry.path( "name" ).asText();
      if ( entry.path( "is_directory" ).asBoolean() ) {
        deleteTree( child, list( child ) );
      } else {
        rest.send( rest.at( api( "/api/2.0/fs/files", child ) ).DELETE() );
      }
    }
    rest.send( rest.at( api( "/api/2.0/fs/directories", dir ) ).DELETE() );
  }

  /** The API path for a volume path, each segment percent-encoded. */
  private static String api( String endpoint, String path ) {
    try {
      return endpoint + new URI( null, null, path, null ).getRawPath();
    } catch ( URISyntaxException e ) {
      throw new IllegalArgumentException( "Bad volume path " + path, e );
    }
  }

  private static InputStream slice( Path source, long offset, long length ) {
    try {
      FileChannel channel = FileChannel.open( source, StandardOpenOption.READ ).position( offset );
      return new Limited( Channels.newInputStream( channel ), length );
    } catch ( IOException e ) {
      throw new java.io.UncheckedIOException( e );
    }
  }

  private static String sha256( Path file ) throws IOException {
    MessageDigest digest = sha256Digest();
    try ( InputStream in = new DigestInputStream( Files.newInputStream( file ), digest ) ) {
      in.transferTo( java.io.OutputStream.nullOutputStream() );
    }
    return HexFormat.of().formatHex( digest.digest() );
  }

  private static MessageDigest sha256Digest() {
    try {
      return MessageDigest.getInstance( "SHA-256" );
    } catch ( NoSuchAlgorithmException e ) {
      throw new IllegalStateException( e );
    }
  }

  /** Reads at most {@code remaining} bytes. */
  private static final class Limited extends FilterInputStream {
    private long remaining;

    Limited( InputStream in, long remaining ) {
      super( in );
      this.remaining = remaining;
    }

    @Override public int read() throws IOException {
      if ( remaining <= 0 ) {
        return -1;
      }
      int b = super.read();
      if ( b >= 0 ) {
        remaining--;
      }
      return b;
    }

    @Override public int read( byte[] b, int off, int len ) throws IOException {
      if ( remaining <= 0 ) {
        return -1;
      }
      int n = super.read( b, off, (int) Math.min( len, remaining ) );
      if ( n > 0 ) {
        remaining -= n;
      }
      return n;
    }
  }
}
