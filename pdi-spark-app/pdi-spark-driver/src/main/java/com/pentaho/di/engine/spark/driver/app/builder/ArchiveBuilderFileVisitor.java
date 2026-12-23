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

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import org.apache.commons.compress.archivers.ArchiveOutputStream;
import org.apache.commons.compress.archivers.zip.ZipArchiveEntry;

import java.io.IOException;
import java.nio.file.FileSystems;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Set;

/**
 * Created by rfellows on 5/8/17.
 */
public class ArchiveBuilderFileVisitor extends SimpleFileVisitor<Path> {

  private static final String GLOB = "glob:";
  ArchiveOutputStream os;
  AppBuilderContext context;
  Set<Path> globExclusions;
  Set<Path> pluginExclusions;


  public ArchiveBuilderFileVisitor( AppBuilderContext context, ArchiveOutputStream os ) {
    this.context = context;
    this.os = os;
    globExclusions = Sets.newHashSet();
    pluginExclusions = Sets.newHashSet();
  }

  @Override
  public FileVisitResult preVisitDirectory( Path dir, BasicFileAttributes attrs ) throws IOException {
    // check for generic glob pattern exclusions
    if ( shouldExcludeDir( dir, GLOB, context.getExclusions() ) ) {
      globExclusions.add( dir );
      return FileVisitResult.SKIP_SUBTREE;
    }

    // check for plugin exclusions
    if ( shouldExcludeDir( dir, GLOB + AppBuilderContext.PLUGIN_GLOB_PATTERN, context.getPluginExclusions() ) ) {
      pluginExclusions.add( dir );
      return FileVisitResult.SKIP_SUBTREE;
    }
    // the folder didn't match any exclusion rules, let it through
    return FileVisitResult.CONTINUE;
  }

  private boolean shouldExcludeDir( Path dir, String patternPrefix, Set<String> exclusions ) {
    PathMatcher matcher;
    for ( String pattern : exclusions ) {
      matcher = FileSystems.getDefault().getPathMatcher( patternPrefix + pattern );
      if ( matcher.matches( dir ) ) {
        return true;
      }
    }
    return false;
  }

  @Override
  public FileVisitResult visitFile( Path file, BasicFileAttributes attrs ) throws IOException {
    if ( isFileExcluded( file ) ) {
      return FileVisitResult.CONTINUE;
    }

    ZipArchiveEntry entry = new ZipArchiveEntry( ZipBuilder.normalizePathForZip( file ) );

    entry.setUnixMode( getUnixMode( file ) );
    os.putArchiveEntry( entry );

    Files.copy( file, os );
    os.closeArchiveEntry();

    return FileVisitResult.CONTINUE;

  }

  int getUnixMode( Path f ) {
    if ( f.toFile().canExecute() ) {
      // -rwxrwxr--
      return 0755;
    } else {
      // -rw-rw-r--
      return 0664;
    }
  }

  boolean isFileExcluded( Path file ) {
    PathMatcher matcher;
    for ( String pattern : context.getExclusions() ) {
      matcher = FileSystems.getDefault().getPathMatcher( GLOB + pattern );
      if ( matcher.matches( file ) ) {
        // found a match on an exclusion rule, skip this file
        globExclusions.add( file );
        return true;
      }
    }
    return false;
  }

  @Override
  public FileVisitResult postVisitDirectory( Path dir, IOException exc ) throws IOException {
    return super.postVisitDirectory( dir, exc );
  }

  public Set<Path> getGlobExclusions() {
    return ImmutableSet.copyOf( globExclusions );
  }

  public Set<Path> getPluginExclusions() {
    return ImmutableSet.copyOf( pluginExclusions );
  }

}
