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

package com.pentaho.di.engine.spark.driver.app.builder;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import org.apache.commons.compress.archivers.ArchiveException;
import org.apache.commons.compress.archivers.ArchiveOutputStream;
import org.apache.commons.compress.archivers.ArchiveStreamFactory;
import org.apache.commons.compress.archivers.zip.ZipArchiveEntry;
import org.pentaho.di.i18n.BaseMessages;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Created by rfellows on 3/30/17.
 */
public class ZipBuilder {
  private static final Class<?> PKG = ZipBuilder.class;

  //messages
  private static final String ERROR_OUTPUT_FILE_ALREADY_EXISTS = "ERROR.OutputFileAlreadyExists";
  private static final String ERROR_FAILED_CREATING_URI = "ERROR.FailedCreatingURI";
  private static final String ERROR_FAILED_BUILD_ZIP = "ERROR.FailedToBuildZip";
  private static final String ERROR_PATH_CANT_BE_BULL = "Error.PathCantBeNull";
  private static final String ZIP = "zip";
  private static final String JAR = "jar";
  private static final String CREATE = "create";
  private static final String USE_TEMP_FILE = "useTempFile";
  private static final String DATA_INTEGRATION = "data-integration";
  private static final String METASTORE_BASE = ".pentaho";
  private static final String KETTLE_BASE = ".kettle";
  private static final char SLASH = '/';

  private Map<String, Object> env = ImmutableMap.of( CREATE, Boolean.toString( true ), USE_TEMP_FILE, Boolean.TRUE );
  private URI uri;
  private AppBuilderContext context;
  private File outputFile;
  private ArchiveBuilderFileVisitor visitor;
  private Map<File, String> extraFiles = Maps.newHashMap();

  public ZipBuilder( AppBuilderContext context ) {
    this.context = context;
    outputFile = new File( context.getOutputLocation(), context.getAssemblyName() );
  }

  public static String normalizePathForZip( Path path ) {
    Objects.requireNonNull( path, BaseMessages.getString( PKG, ERROR_PATH_CANT_BE_BULL ) );
    String filePath = path.toString();
    int index = filePath.indexOf( DATA_INTEGRATION );
    int metaStoreIndex = filePath.indexOf( METASTORE_BASE );
    int sharedObjectsIndex = filePath.indexOf( KETTLE_BASE );
    if ( index >= 0 ) {
      return filePath.substring( index );
    } else if ( metaStoreIndex >= 0 ) {
      return filePath.substring( metaStoreIndex );
    } else if ( sharedObjectsIndex >= 0 ) {
      return filePath.substring( sharedObjectsIndex );
    } else {
      return filePath;
    }
  }

  public void compress() throws IOException {
    try {
      Files.deleteIfExists( outputFile.toPath() );
    } catch ( IOException e ) {
      throw new IOException(
        BaseMessages.getString( PKG, ERROR_OUTPUT_FILE_ALREADY_EXISTS, outputFile.getAbsolutePath() ), e );
    }
    try {
      uri = new URI( JAR, outputFile.toURI().toString(), null );
    } catch ( URISyntaxException e ) {
      throw new IOException( BaseMessages.getString( PKG, ERROR_FAILED_CREATING_URI, outputFile.toURI().toString() ),
        e );
    }

    try ( FileOutputStream fos = new FileOutputStream( outputFile );
          ArchiveOutputStream aos = new ArchiveStreamFactory().createArchiveOutputStream( getArchiveName(), fos ) ) {
      visitor = new ArchiveBuilderFileVisitor( context, aos );
      Files.walkFileTree( Paths.get( context.getPdiLocation().toURI() ), visitor );

      if ( extraFiles.size() > 0 ) {
        extraFiles.forEach( ( key, value ) -> {
          // strip off any leading slash, just in case it was added to indicate root level
          if ( value.indexOf( SLASH ) == 0 ) {
            value = value.substring( 1 );
          }
          ZipArchiveEntry extra = new ZipArchiveEntry( value );
          if ( key.canExecute() ) {
            // -rwxrwxr--
            extra.setUnixMode( 0755 );
          } else {
            // -rw-rw-r--
            extra.setUnixMode( 0664 );
          }
          try {
            aos.putArchiveEntry( extra );
            Files.copy( key.toPath(), aos );
            aos.closeArchiveEntry();
          } catch ( IOException e ) {
            // couldn't add the extra file to the zip
          }
        } );
      }

    } catch ( ArchiveException e ) {
      throw new IOException( BaseMessages.getString( PKG, ERROR_FAILED_BUILD_ZIP, outputFile.getAbsolutePath() ), e );
    }

  }

  /** Entry of the metastore folder in the metastore zip. The driver and the executors expect it, even when empty. */
  static final String METASTORE_ENTRY = METASTORE_BASE + SLASH;
  /** Entry of the shared objects file in the metastore zip. */
  static final String SHARED_OBJECTS_ENTRY = KETTLE_BASE + SLASH + "shared.xml";

  /**
   * Writes the metastore zip: a {@code .pentaho/} folder with the content of the metastore folder of the context (if
   * one was given), and {@code .kettle/shared.xml} from the shared objects file of the context (if one was given).
   * Entry names are relative to the folder or file that was given, whatever its name or location.
   *
   * @return the names of the entries written, in order
   */
  public java.util.List<String> compressMetaStore() throws IOException {
    try {
      Files.deleteIfExists( outputFile.toPath() );
    } catch ( IOException e ) {
      throw new IOException(
        BaseMessages.getString( PKG, ERROR_OUTPUT_FILE_ALREADY_EXISTS, outputFile.getAbsolutePath() ), e );
    }
    java.util.List<String> entries = new java.util.ArrayList<>();
    try ( FileOutputStream fos = new FileOutputStream( outputFile );
          ArchiveOutputStream aos = new ArchiveStreamFactory().createArchiveOutputStream( getArchiveName(), fos ) ) {
      ZipArchiveEntry root = new ZipArchiveEntry( METASTORE_ENTRY );
      aos.putArchiveEntry( root );
      aos.closeArchiveEntry();
      entries.add( METASTORE_ENTRY );
      if ( context.getMetaStoreLocation() != null ) {
        Path base = context.getMetaStoreLocation().toPath();
        java.util.List<Path> files;
        try ( java.util.stream.Stream<Path> walk = Files.walk( base ) ) {
          files = walk.filter( Files::isRegularFile ).sorted().collect( java.util.stream.Collectors.toList() );
        }
        for ( Path file : files ) {
          String name = METASTORE_ENTRY + base.relativize( file ).toString().replace( File.separatorChar, SLASH );
          addEntry( aos, file, name );
          entries.add( name );
        }
      }
      if ( context.getSharedObjectsLocation() != null ) {
        addEntry( aos, context.getSharedObjectsLocation().toPath(), SHARED_OBJECTS_ENTRY );
        entries.add( SHARED_OBJECTS_ENTRY );
      }
    } catch ( ArchiveException e ) {
      throw new IOException( BaseMessages.getString( PKG, ERROR_FAILED_BUILD_ZIP, outputFile.getAbsolutePath() ), e );
    }
    return entries;
  }

  private static void addEntry( ArchiveOutputStream aos, Path file, String name ) throws IOException {
    ZipArchiveEntry entry = new ZipArchiveEntry( name );
    entry.setUnixMode( 0644 );
    aos.putArchiveEntry( entry );
    Files.copy( file, aos );
    aos.closeArchiveEntry();
  }

  /**
   * Before calling compress, use this to include extra files in the archive
   *
   * @param file
   * @param locationInZip
   */
  public void addExtraFile( File file, String locationInZip ) {
    if ( file != null && file.exists() && file.isFile() ) {
      extraFiles.put( file, locationInZip );
    }
  }

  public Set<Path> getExcludedPlugins() {
    if ( visitor != null && visitor.getPluginExclusions() != null ) {
      return visitor.getPluginExclusions();
    } else {
      return Collections.emptySet();
    }
  }

  public Map<File, String> getExtraFiles() {
    return ImmutableMap.copyOf( extraFiles );
  }

  @VisibleForTesting
  String getArchiveName() {
    return ZIP;
  }
}
