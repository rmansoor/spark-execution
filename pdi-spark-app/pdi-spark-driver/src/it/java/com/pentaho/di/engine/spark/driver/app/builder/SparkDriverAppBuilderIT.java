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

import com.google.common.collect.Sets;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;


/**
 * Created by rfellows on 3/30/17.
 */
public class SparkDriverAppBuilderIT {

  private static final String PDI_SPARK_METASTORE_ZIP = "pdi-spark-metastore.zip";
  private static final String METASTORE_PATH = "/.pentaho/metastore";
  private static final String SHARED_OBJECTS_PATH = "/.kettle/shared.xml";
  private static final String SHOULD_EXIST_IN_ZIP_MSG = " should exist in the zip file";
  @Test
  public void testMain() throws Exception {
    SparkDriverAppBuilder
      .main( new String[] { "-p", "target/it-resources/data-integration", "-o", "target", "-m", "target/it-classes/.pentaho",
        "-s", "target/it-classes/.kettle/shared.xml", "-e", "pdi-pur-plugin", "kettle-*" } );

    File zipFile = new File( "target", AppBuilderContext.DEFAULT_ASSEMBLY_NAME );
    assertTrue( zipFile.exists() );

    URI zipUri = URI.create( "jar:" + zipFile.toURI() );

    try ( FileSystem zipfs = FileSystems.newFileSystem( zipUri, new HashMap<String, String>() ) ) {
      Path metastoreZip = zipfs.getPath( "/" + PDI_SPARK_METASTORE_ZIP );
      assertTrue( PDI_SPARK_METASTORE_ZIP + SHOULD_EXIST_IN_ZIP_MSG, Files.exists( metastoreZip ) );

      try ( FileSystem metaStoreZipfs = FileSystems.newFileSystem( metastoreZip ) ) {

        Path metaStoreRoot = metaStoreZipfs.getPath( METASTORE_PATH );
        assertTrue( METASTORE_PATH + SHOULD_EXIST_IN_ZIP_MSG, Files.exists( metaStoreRoot ) );
        Path sharedObjectsRoot = metaStoreZipfs.getPath( SHARED_OBJECTS_PATH );
        assertTrue( SHARED_OBJECTS_PATH + SHOULD_EXIST_IN_ZIP_MSG, Files.exists( sharedObjectsRoot ) );
      }

      Path root = zipfs.getPath( "/data-integration" );
      Set<String> exclusions = Sets.newHashSet( AppBuilderContext.DEFAULT_GLOB_EXCLUSIONS );
      exclusions.add( "**/lib" );
      exclusions.add( "**/pwd" );

      Set<String> allowedFiles = new HashSet<>();
      allowedFiles.add( "/data-integration/spark-execution-daemon/daemon.sh" );
      ExclusionCheckingFileVisitor visitor = new ExclusionCheckingFileVisitor( exclusions, allowedFiles );
      Files.walkFileTree( root, visitor );
      assertEquals( 0, visitor.badFiles.size() );
    }
  }

  class ExclusionCheckingFileVisitor extends SimpleFileVisitor<Path> {
    Set<String> exclusions;
    Set<String> allowedFiles;
    Set<Path> badFiles = Sets.newHashSet();
    Set<Path> goodFiles = Sets.newHashSet();

    public ExclusionCheckingFileVisitor( Set<String> exclusions, Set<String> allowedFiles ) {
      this.exclusions = exclusions;
      this.allowedFiles = allowedFiles;
    }

    @Override
    public FileVisitResult visitFile( Path file, BasicFileAttributes attrs ) throws IOException {
      PathMatcher matcher;
      for ( String exclusion : exclusions ) {
        // make sure the file doesn't match any pattern defined in the exclusions
        matcher = FileSystems.getDefault().getPathMatcher( "glob:" + exclusion );
        if ( matcher.matches( file ) && !allowedFiles.contains( file.toString() ) ) {
          // this shouldn't happen
          badFiles.add( file );
        } else {
          goodFiles.add( file );
        }
      }
      return FileVisitResult.CONTINUE;
    }
  }

}
