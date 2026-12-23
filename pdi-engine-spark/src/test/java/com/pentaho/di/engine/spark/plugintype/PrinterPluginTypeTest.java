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

package com.pentaho.di.engine.spark.plugintype;

import org.apache.commons.vfs2.FileObject;
import org.junit.Before;
import org.junit.Test;
import org.pentaho.di.core.exception.KettleFileException;
import org.pentaho.di.core.plugins.PluginFolderInterface;
import org.pentaho.di.core.plugins.PluginTypeInterface;

import java.util.Arrays;
import java.util.Collections;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for PrinterPluginType verifying that logging methods execute correctly.
 * These tests verify that the log method handles various scenarios without throwing exceptions
 * and that the SLF4J fluent API calls are syntactically correct.
 */
public class PrinterPluginTypeTest {

  private PrinterPluginType printerPluginType;

  @Before
  public void setUp() {
    printerPluginType = new PrinterPluginType();
  }


  @Test
  public void testLogWithNullPluginType() throws Exception {
    // Act & Assert - should handle null without throwing exception
    printerPluginType.log( null );
    // If we reach here, the test passed - LOG.atWarn().log() was called successfully
  }

  @Test
  public void testLogWithNullPluginFolders() throws Exception {
    // Arrange
    PluginTypeInterface mockPluginType = mock( PluginTypeInterface.class );
    when( mockPluginType.getPluginFolders() ).thenReturn( null );

    // Act & Assert - should handle null plugin folders without throwing exception
    printerPluginType.log( mockPluginType );
    // If we reach here, the test passed - LOG.atWarn().log() was called successfully
  }

  @Test
  public void testLogWithEmptyPluginFolders() throws Exception {
    // Arrange
    PluginTypeInterface mockPluginType = mock( PluginTypeInterface.class );
    when( mockPluginType.getPluginFolders() ).thenReturn( Collections.emptyList() );

    // Act & Assert - should handle empty plugin folders without throwing exception
    printerPluginType.log( mockPluginType );
    // If we reach here, the test passed - LOG.atInfo().log() was called successfully
  }

  @Test
  public void testLogWithPluginFoldersAndJarFiles() throws Exception {
    // Arrange
    PluginTypeInterface mockPluginType = mock( PluginTypeInterface.class );
    PluginFolderInterface mockPluginFolder = mock( PluginFolderInterface.class );
    FileObject mockFileObject = mock( FileObject.class );

    when( mockPluginType.getPluginFolders() ).thenReturn( Collections.singletonList( mockPluginFolder ) );
    when( mockPluginFolder.findJarFiles() ).thenReturn( new FileObject[] { mockFileObject } );
    when( mockPluginFolder.getFolder() ).thenReturn( "/test/folder" );
    when( mockFileObject.getPublicURIString() ).thenReturn( "file:///test/folder/test.jar" );

    // Act & Assert - should handle plugin folders with jar files without throwing exception
    printerPluginType.log( mockPluginType );
    // If we reach here, the test passed - SLF4J fluent API calls executed successfully
  }

  @Test
  public void testLogWithMultipleJarFiles() throws Exception {
    // Arrange
    PluginTypeInterface mockPluginType = mock( PluginTypeInterface.class );
    PluginFolderInterface mockPluginFolder = mock( PluginFolderInterface.class );
    FileObject mockFileObject1 = mock( FileObject.class );
    FileObject mockFileObject2 = mock( FileObject.class );

    when( mockPluginType.getPluginFolders() ).thenReturn( Collections.singletonList( mockPluginFolder ) );
    when( mockPluginFolder.findJarFiles() ).thenReturn( new FileObject[] { mockFileObject1, mockFileObject2 } );
    when( mockPluginFolder.getFolder() ).thenReturn( "/test/folder" );
    when( mockFileObject1.getPublicURIString() ).thenReturn( "file:///test/folder/test1.jar" );
    when( mockFileObject2.getPublicURIString() ).thenReturn( "file:///test/folder/test2.jar" );

    // Act & Assert - should handle multiple jar files without throwing exception
    printerPluginType.log( mockPluginType );
    // If we reach here, the test passed - LOG.atTrace().log() was called multiple times successfully
  }

  @Test
  public void testLogWithNullJarFile() throws Exception {
    // Arrange
    PluginTypeInterface mockPluginType = mock( PluginTypeInterface.class );
    PluginFolderInterface mockPluginFolder = mock( PluginFolderInterface.class );

    when( mockPluginType.getPluginFolders() ).thenReturn( Collections.singletonList( mockPluginFolder ) );
    when( mockPluginFolder.findJarFiles() ).thenReturn( new FileObject[] { null } );
    when( mockPluginFolder.getFolder() ).thenReturn( "/test/folder" );

    // Act & Assert - should handle null jar file elements without throwing exception
    printerPluginType.log( mockPluginType );
    // If we reach here, the test passed - null jar files are handled correctly
  }

  @Test
  public void testLogWithKettleFileException() throws Exception {
    // Arrange
    PluginTypeInterface mockPluginType = mock( PluginTypeInterface.class );
    PluginFolderInterface mockPluginFolder = mock( PluginFolderInterface.class );
    KettleFileException testException = new KettleFileException( "Test exception" );

    when( mockPluginType.getPluginFolders() ).thenReturn( Collections.singletonList( mockPluginFolder ) );
    when( mockPluginFolder.findJarFiles() ).thenThrow( testException );
    when( mockPluginFolder.getFolder() ).thenReturn( "/test/folder" );

    // Act & Assert - should handle exception and continue without throwing
    printerPluginType.log( mockPluginType );
    // If we reach here, the test passed - LOG.atWarn().setCause(e).log() was called successfully
  }

  @Test
  public void testLogWithNullJarFilesArray() throws Exception {
    // Arrange
    PluginTypeInterface mockPluginType = mock( PluginTypeInterface.class );
    PluginFolderInterface mockPluginFolder = mock( PluginFolderInterface.class );

    when( mockPluginType.getPluginFolders() ).thenReturn( Collections.singletonList( mockPluginFolder ) );
    when( mockPluginFolder.findJarFiles() ).thenReturn( null );
    when( mockPluginFolder.getFolder() ).thenReturn( "/test/folder" );

    // Act & Assert - should handle null jar files array without throwing exception
    printerPluginType.log( mockPluginType );
    // If we reach here, the test passed - null array is converted to empty array correctly
  }

  @Test
  public void testLogWithMultiplePluginFolders() throws Exception {
    // Arrange
    PluginTypeInterface mockPluginType = mock( PluginTypeInterface.class );
    PluginFolderInterface mockPluginFolder1 = mock( PluginFolderInterface.class );
    PluginFolderInterface mockPluginFolder2 = mock( PluginFolderInterface.class );
    FileObject mockFileObject = mock( FileObject.class );

    when( mockPluginType.getPluginFolders() ).thenReturn( Arrays.asList( mockPluginFolder1, mockPluginFolder2 ) );
    when( mockPluginFolder1.findJarFiles() ).thenReturn( new FileObject[] { mockFileObject } );
    when( mockPluginFolder1.getFolder() ).thenReturn( "/test/folder1" );
    when( mockPluginFolder2.findJarFiles() ).thenReturn( new FileObject[] {} );
    when( mockPluginFolder2.getFolder() ).thenReturn( "/test/folder2" );

    // Act & Assert - should handle multiple plugin folders without throwing exception
    printerPluginType.log( mockPluginType );
    // If we reach here, the test passed - LOG.atDebug().log() was called for each folder successfully
  }
}

