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

package com.pentaho.di.engine.spark.daemon.spark.util;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;

/**
 * Utility class for Path-based file operations.
 * Provides methods that mirror functionality from Apache Commons IO FileUtils,
 * but using java.nio.file.Path instead of java.io.File.
 */
public class PathUtils {

  private PathUtils() {
    // Private constructor to prevent instantiation
  }

  /**
   * Deletes a directory recursively.
   * <p>
   * This method mimics the behavior of org.apache.commons.io.FileUtils#deleteDirectory.
   * It will delete the directory and all of its contents (files and subdirectories).
   * </p>
   *
   * @param directory the directory to delete, must not be null
   * @throws IOException              if an I/O error occurs
   * @throws IllegalArgumentException if the directory is null
   * @throws IllegalArgumentException if the path exists but is not a directory
   */
  public static void deleteDirectory( Path directory ) throws IOException {
    if ( directory == null ) {
      throw new IllegalArgumentException( "Directory must not be null" );
    }

    if ( !Files.exists( directory ) ) {
      return;
    }

    if ( !Files.isDirectory( directory ) ) {
      throw new IllegalArgumentException( "Path exists but is not a directory: " + directory );
    }

    Files.walkFileTree( directory, new SimpleFileVisitor<Path>() {
      @Override
      public FileVisitResult visitFile( Path file, BasicFileAttributes attrs ) throws IOException {
        Files.delete( file );
        return FileVisitResult.CONTINUE;
      }

      @Override
      public FileVisitResult postVisitDirectory( Path dir, IOException exc ) throws IOException {
        if ( exc != null ) {
          throw exc;
        }
        Files.delete( dir );
        return FileVisitResult.CONTINUE;
      }
    } );
  }
}

