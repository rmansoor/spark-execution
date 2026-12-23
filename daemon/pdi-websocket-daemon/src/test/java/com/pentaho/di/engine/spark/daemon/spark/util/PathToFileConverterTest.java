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

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Unit tests for PathToFileConverter class.
 * Uses JUnit's TemporaryFolder rule to create temporary files for testing.
 */
public class PathToFileConverterTest {

  @Rule
  public TemporaryFolder temporaryFolder = new TemporaryFolder();

  private final PathToFileConverter converter = new PathToFileConverter();

  @Test
  public void testApplyConvertsPathToFile() throws IOException {
    // Create a temporary file
    File tempFile = temporaryFolder.newFile( "test-file.txt" );

    // Get the Path from the File
    Path path = tempFile.toPath();

    // Apply the converter
    File result = converter.apply( path );

    // Verify the conversion
    assertNotNull( "Converted file should not be null", result );
    assertEquals( "File paths should match", tempFile.getAbsolutePath(), result.getAbsolutePath() );
    assertTrue( "File should exist", result.exists() );
    assertTrue( "Should be a file", result.isFile() );
  }

  @Test
  public void testApplyWithDirectory() throws IOException {
    // Create a temporary directory
    File tempDir = temporaryFolder.newFolder( "test-dir" );

    // Get the Path from the directory
    Path path = tempDir.toPath();

    // Apply the converter
    File result = converter.apply( path );

    // Verify the conversion
    assertNotNull( "Converted file should not be null", result );
    assertEquals( "Directory paths should match", tempDir.getAbsolutePath(), result.getAbsolutePath() );
    assertTrue( "Directory should exist", result.exists() );
    assertTrue( "Should be a directory", result.isDirectory() );
  }

  @Test
  public void testApplyWithNestedPath() throws IOException {
    // Create a nested directory structure
    File parentDir = temporaryFolder.newFolder( "parent" );
    File childDir = new File( parentDir, "child" );
    assertTrue( "Child directory should be created", childDir.mkdir() );

    File nestedFile = new File( childDir, "nested-file.txt" );
    assertTrue( "Nested file should be created", nestedFile.createNewFile() );

    // Get the Path from the nested file
    Path path = nestedFile.toPath();

    // Apply the converter
    File result = converter.apply( path );

    // Verify the conversion
    assertNotNull( "Converted file should not be null", result );
    assertEquals( "File paths should match", nestedFile.getAbsolutePath(), result.getAbsolutePath() );
    assertTrue( "File should exist", result.exists() );
    assertTrue( "Should be a file", result.isFile() );
  }

  @Test
  public void testApplyWithNonExistentPath() {
    // Create a path to a non-existent file
    File nonExistentFile = new File( temporaryFolder.getRoot(), "non-existent-file.txt" );
    Path path = nonExistentFile.toPath();

    // Apply the converter
    File result = converter.apply( path );

    // Verify the conversion works even if the file doesn't exist
    assertNotNull( "Converted file should not be null", result );
    assertEquals( "File paths should match", nonExistentFile.getAbsolutePath(), result.getAbsolutePath() );
    assertFalse( "File should not exist", result.exists() );
  }
}

