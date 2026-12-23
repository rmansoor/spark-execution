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

import com.google.common.jimfs.Configuration;
import com.google.common.jimfs.Jimfs;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.MockedStatic;

import java.io.IOException;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.ArgumentMatchers.any;

/**
 * Unit tests for PathUtils class.
 * Uses Google's Jimfs for in-memory filesystem testing.
 */
public class PathUtilsTest {

  private FileSystem fileSystem;


  @Before
  public void setUp() {
    // Create an in-memory filesystem for testing
    fileSystem = Jimfs.newFileSystem( Configuration.unix() );
  }

  @After
  public void tearDown() throws IOException {
    if ( fileSystem != null ) {
      fileSystem.close();
    }
  }

  @Test
  public void testDeleteEmptyDirectory() throws IOException {
    // Create an empty directory
    Path emptyDir = fileSystem.getPath( "/emptyDir" );
    Files.createDirectory( emptyDir );
    assertTrue( "Directory should exist before deletion", Files.exists( emptyDir ) );

    // Delete the empty directory
    PathUtils.deleteDirectory( emptyDir );

    // Verify the directory no longer exists
    assertFalse( "Directory should not exist after deletion", Files.exists( emptyDir ) );
  }

  @Test
  public void testDeleteDirectoryWithFiles() throws IOException {
    // Create a directory with files
    Path dir = fileSystem.getPath( "/dirWithFiles" );
    Files.createDirectory( dir );

    Path file1 = dir.resolve( "file1.txt" );
    Path file2 = dir.resolve( "file2.txt" );
    Path file3 = dir.resolve( "file3.txt" );

    Files.createFile( file1 );
    Files.createFile( file2 );
    Files.createFile( file3 );

    assertTrue( "Directory should exist", Files.exists( dir ) );
    assertTrue( "File1 should exist", Files.exists( file1 ) );
    assertTrue( "File2 should exist", Files.exists( file2 ) );
    assertTrue( "File3 should exist", Files.exists( file3 ) );

    // Delete the directory
    PathUtils.deleteDirectory( dir );

    // Verify everything is deleted
    assertFalse( "Directory should not exist after deletion", Files.exists( dir ) );
    assertFalse( "File1 should not exist after deletion", Files.exists( file1 ) );
    assertFalse( "File2 should not exist after deletion", Files.exists( file2 ) );
    assertFalse( "File3 should not exist after deletion", Files.exists( file3 ) );
  }

  @Test
  public void testDeleteDirectoryWithNestedDirectories() throws IOException {
    // Create a nested directory structure
    Path rootDir = fileSystem.getPath( "/rootDir" );
    Path subDir1 = rootDir.resolve( "subDir1" );
    Path subDir2 = rootDir.resolve( "subDir2" );
    Path nestedDir = subDir1.resolve( "nestedDir" );

    Files.createDirectories( nestedDir );
    Files.createDirectories( subDir2 );

    // Create files at various levels
    Path rootFile = rootDir.resolve( "root.txt" );
    Path subFile1 = subDir1.resolve( "sub1.txt" );
    Path nestedFile = nestedDir.resolve( "nested.txt" );
    Path subFile2 = subDir2.resolve( "sub2.txt" );

    Files.createFile( rootFile );
    Files.createFile( subFile1 );
    Files.createFile( nestedFile );
    Files.createFile( subFile2 );

    assertTrue( "Root directory should exist", Files.exists( rootDir ) );
    assertTrue( "Nested directory should exist", Files.exists( nestedDir ) );

    // Delete the entire directory tree
    PathUtils.deleteDirectory( rootDir );

    // Verify everything is deleted
    assertFalse( "Root directory should not exist", Files.exists( rootDir ) );
    assertFalse( "SubDir1 should not exist", Files.exists( subDir1 ) );
    assertFalse( "SubDir2 should not exist", Files.exists( subDir2 ) );
    assertFalse( "Nested directory should not exist", Files.exists( nestedDir ) );
    assertFalse( "Root file should not exist", Files.exists( rootFile ) );
    assertFalse( "SubFile1 should not exist", Files.exists( subFile1 ) );
    assertFalse( "Nested file should not exist", Files.exists( nestedFile ) );
    assertFalse( "SubFile2 should not exist", Files.exists( subFile2 ) );
  }

  @Test
  public void testDeleteDirectoryWithDeepNesting() throws IOException {
    // Create a deeply nested directory structure
    Path deepDir = fileSystem.getPath( "/level1/level2/level3/level4/level5" );
    Files.createDirectories( deepDir );

    // Create files at each level
    Path file1 = fileSystem.getPath( "/level1/file1.txt" );
    Path file2 = fileSystem.getPath( "/level1/level2/file2.txt" );
    Path file3 = fileSystem.getPath( "/level1/level2/level3/file3.txt" );
    Path file4 = fileSystem.getPath( "/level1/level2/level3/level4/file4.txt" );
    Path file5 = fileSystem.getPath( "/level1/level2/level3/level4/level5/file5.txt" );

    Files.createFile( file1 );
    Files.createFile( file2 );
    Files.createFile( file3 );
    Files.createFile( file4 );
    Files.createFile( file5 );

    Path rootDir = fileSystem.getPath( "/level1" );
    assertTrue( "Root directory should exist", Files.exists( rootDir ) );
    assertTrue( "Deep directory should exist", Files.exists( deepDir ) );

    // Delete the entire tree
    PathUtils.deleteDirectory( rootDir );

    // Verify everything is deleted
    assertFalse( "Root directory should not exist", Files.exists( rootDir ) );
    assertFalse( "Deep directory should not exist", Files.exists( deepDir ) );
  }

  @Test
  public void testDeleteNonExistentDirectory() throws IOException {
    // Try to delete a directory that doesn't exist
    Path nonExistent = fileSystem.getPath( "/doesNotExist" );
    assertFalse( "Directory should not exist", Files.exists( nonExistent ) );

    // Should not throw an exception, just return silently
    PathUtils.deleteDirectory( nonExistent );

    // Still should not exist
    assertFalse( "Directory should still not exist", Files.exists( nonExistent ) );
  }

  @Test
  public void testDeleteNullDirectory() {
    // Should throw IllegalArgumentException for null input
    assertThrows( IllegalArgumentException.class, () -> PathUtils.deleteDirectory( null ) );
  }

  @Test
  public void testDeleteFileInsteadOfDirectory() throws IOException {
    // Create a file (not a directory)
    Path file = fileSystem.getPath( "/regularFile.txt" );
    Files.createFile( file );
    assertTrue( "File should exist", Files.exists( file ) );
    assertTrue( "Path should be a regular file", Files.isRegularFile( file ) );

    // Should throw IllegalArgumentException because it's not a directory
    assertThrows( IllegalArgumentException.class, () -> PathUtils.deleteDirectory( file ) );
  }

  @Test
  public void testDeleteDirectoryWithHiddenFiles() throws IOException {
    // Create a directory with hidden files (files starting with .)
    Path dir = fileSystem.getPath( "/dirWithHidden" );
    Files.createDirectory( dir );

    Path regularFile = dir.resolve( "regular.txt" );
    Path hiddenFile = dir.resolve( ".hidden" );
    Path hiddenDir = dir.resolve( ".hiddenDir" );

    Files.createFile( regularFile );
    Files.createFile( hiddenFile );
    Files.createDirectory( hiddenDir );

    Path hiddenDirFile = hiddenDir.resolve( "fileInHidden.txt" );
    Files.createFile( hiddenDirFile );

    assertTrue( "Directory should exist", Files.exists( dir ) );
    assertTrue( "Hidden file should exist", Files.exists( hiddenFile ) );
    assertTrue( "Hidden directory should exist", Files.exists( hiddenDir ) );

    // Delete the directory
    PathUtils.deleteDirectory( dir );

    // Verify everything is deleted including hidden files
    assertFalse( "Directory should not exist", Files.exists( dir ) );
    assertFalse( "Regular file should not exist", Files.exists( regularFile ) );
    assertFalse( "Hidden file should not exist", Files.exists( hiddenFile ) );
    assertFalse( "Hidden directory should not exist", Files.exists( hiddenDir ) );
  }

  @Test
  public void testDeleteDirectoryWithSpecialCharacters() throws IOException {
    // Create a directory with special characters in names
    Path dir = fileSystem.getPath( "/specialDir" );
    Files.createDirectory( dir );

    Path file1 = dir.resolve( "file with spaces.txt" );
    Path file2 = dir.resolve( "file-with-dashes.txt" );
    Path file3 = dir.resolve( "file_with_underscores.txt" );

    Files.createFile( file1 );
    Files.createFile( file2 );
    Files.createFile( file3 );

    assertTrue( "Directory should exist", Files.exists( dir ) );

    // Delete the directory
    PathUtils.deleteDirectory( dir );

    // Verify everything is deleted
    assertFalse( "Directory should not exist", Files.exists( dir ) );
    assertFalse( "File with spaces should not exist", Files.exists( file1 ) );
    assertFalse( "File with dashes should not exist", Files.exists( file2 ) );
    assertFalse( "File with underscores should not exist", Files.exists( file3 ) );
  }

  @Test
  public void testDeleteLargeDirectory() throws IOException {
    // Create a directory with many files
    Path dir = fileSystem.getPath( "/largeDir" );
    Files.createDirectory( dir );

    // Create 100 files
    for ( int i = 0; i < 100; i++ ) {
      Path file = dir.resolve( "file" + i + ".txt" );
      Files.createFile( file );
    }

    // Create some subdirectories with files
    for ( int i = 0; i < 10; i++ ) {
      Path subDir = dir.resolve( "subDir" + i );
      Files.createDirectory( subDir );
      for ( int j = 0; j < 10; j++ ) {
        Path file = subDir.resolve( "file" + j + ".txt" );
        Files.createFile( file );
      }
    }

    assertTrue( "Directory should exist", Files.exists( dir ) );

    // Delete the entire directory
    PathUtils.deleteDirectory( dir );

    // Verify it's deleted
    assertFalse( "Directory should not exist", Files.exists( dir ) );
  }
}

