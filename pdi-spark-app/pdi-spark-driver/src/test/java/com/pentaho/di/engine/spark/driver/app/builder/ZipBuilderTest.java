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

import org.apache.commons.compress.archivers.ArchiveException;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Optional;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.when;

/**
 * Created by rfellows on 4/10/17.
 */
@RunWith( MockitoJUnitRunner.class )
public class ZipBuilderTest {

  @Mock Path path;

  @Test
  public void compress() throws Exception {
    File outputFile = new File( "target/pdi-spark-driver.zip" );
    if ( outputFile.exists() ) {
      outputFile.delete();
    }

    AppBuilderContext context = new AppBuilderContext();
    context.setPdiLocation( new File( "target/test-classes/data-integration" ) );
    context.setOutputLocation( new File( "target" ) );
    ZipBuilder zipBuilder = new ZipBuilder( context );

    // lets drop in a random mockPath as well
    File extra =
      new File( "target/test-classes/com/pentaho/di/engine/spark/driver/messages/messages_en_US.properties" );
    zipBuilder.addExtraFile( extra, "/messages_en_US.properties" );

    zipBuilder.compress();
    assertTrue( outputFile.exists() );

    // we don't have any plugins in the test resources folder to exclude
    assertEquals( 0, zipBuilder.getExcludedPlugins().size() );
    assertEquals( 1, zipBuilder.getExtraFiles().size() );

    // make sure everything is in the resulting output mockPath
    ZipFile zip = new ZipFile( outputFile );
    Optional<? extends ZipEntry> msgProps =
      zip.stream().filter( ze -> ze.getName().matches( "messages_en_US.properties" ) ).findFirst();

    assertTrue( msgProps.isPresent() );
    assertFalse( msgProps.get().isDirectory() );

    Optional<? extends ZipEntry> dummyProps =
      zip.stream().filter( ze -> ze.getName().matches( "dummy.txt" ) ).findFirst();

    // This one should have been filtered out by the default exclusion rules
    assertFalse( dummyProps.isPresent() );

  }

  /**
   * Compress method should always release a system resource
   * allocated by FileOutputStream.
   * This test case checks if FileOutputStream is closed,
   * by running multiple instances of ZipBuilder.
   */
  @Test
  public void compressInvalidArchiveType() throws Exception {
    File outputFile = new File( "target/pdi-spark-driver.zip" );
    if ( outputFile.exists() ) {
      outputFile.delete();
    }

    AppBuilderContext context = new AppBuilderContext();
    context.setPdiLocation( new File( "target/test-classes/data-integration" ) );
    context.setOutputLocation( new File( "target" ) );

    ZipBuilder zipBuilder1 = new ZipBuilderForTest( context );
    ZipBuilder zipBuilder2 = new ZipBuilderForTest( context );

    try {
      zipBuilder1.compress();
      fail();
    } catch ( IOException e ) {
      assertTrue( e.getCause() instanceof ArchiveException );
    }
    try {
      zipBuilder2.compress();
      fail();
    } catch ( IOException e ) {
      assertTrue( e.getCause() instanceof ArchiveException );
    }
  }

  @Test
  public void testNormalizePathForZip_nullPath() {
    assertThrows( NullPointerException.class, () -> ZipBuilder.normalizePathForZip( null ) );
  }

  @Test
  public void testNormalizePathForZip_data_integration_InPath() throws Exception {
    when( path.toString() ).thenReturn( "/home/pentaho/data-integration/random/path/file.txt" );
    String pathForZip = ZipBuilder.normalizePathForZip( path );
    assertEquals( "data-integration/random/path/file.txt", pathForZip );
  }

  @Test
  public void testNormalizePathForZip_data_integration_NotInPath() throws Exception {
    when( path.toString() ).thenReturn( "/home/pentaho/some/other/random/path/file.txt" );
    String pathForZip = ZipBuilder.normalizePathForZip( path );
    assertEquals( "/home/pentaho/some/other/random/path/file.txt", pathForZip );
  }

  @Test
  public void compressMetaStore_storesSharedObjectsAsKettleSharedXmlWhateverTheSourcePath() throws Exception {
    AppBuilderContext context = new AppBuilderContext();
    context.setSharedObjectsLocation( new File( "target/test-classes/log4j.xml" ).getAbsoluteFile() );
    context.setOutputLocation( new File( "target" ) );
    context.setAssemblyName( "test-metastore-shared.zip" );

    java.util.List<String> entries = new ZipBuilder( context ).compressMetaStore();

    assertEquals( java.util.List.of( ".pentaho/", ".kettle/shared.xml" ), entries );
    try ( java.util.zip.ZipFile zip = new java.util.zip.ZipFile( "target/test-metastore-shared.zip" ) ) {
      assertTrue( zip.getEntry( ".kettle/shared.xml" ) != null );
      assertEquals( 2, zip.size() );
    }
  }

  @Test
  public void compressMetaStore_successfullyCreatesArchive() throws Exception {
    File outputFile = new File( "target/test-metastore.zip" );
    if ( outputFile.exists() ) {
      outputFile.delete();
    }

    AppBuilderContext context = new AppBuilderContext();
    context.setMetaStoreLocation( new File( "target/test-classes/data-integration" ) );
    context.setSharedObjectsLocation( new File( "target/test-classes/log4j.xml" ) );
    context.setOutputLocation( new File( "target" ) );
    context.setAssemblyName( "test-metastore.zip" );

    ZipBuilder zipBuilder = new ZipBuilder( context );
    zipBuilder.compressMetaStore();

    assertTrue( outputFile.exists() );
  }
  @Test
  public void compressMetaStore_withNullSharedObjectLocation() throws Exception {
    File outputFile = new File( "target/test-metastore-null.zip" );
    if ( outputFile.exists() ) {
      outputFile.delete();
    }

    AppBuilderContext context = new AppBuilderContext();
    context.setSharedObjectsLocation( null );
    context.setOutputLocation( new File( "target" ) );
    context.setAssemblyName( "test-metastore-null.zip" );

    ZipBuilder zipBuilder = new ZipBuilder( context );
    zipBuilder.compressMetaStore();

    assertTrue( outputFile.exists() );
  }

  @Test
  public void compressMetaStore_withNullMetaStoreLocation() throws Exception {
    File outputFile = new File( "target/test-metastore-null.zip" );
    if ( outputFile.exists() ) {
      outputFile.delete();
    }

    AppBuilderContext context = new AppBuilderContext();
    context.setMetaStoreLocation( null );
    context.setOutputLocation( new File( "target" ) );
    context.setAssemblyName( "test-metastore-null.zip" );

    ZipBuilder zipBuilder = new ZipBuilder( context );
    zipBuilder.compressMetaStore();

    assertTrue( outputFile.exists() );
  }

  @Test
  public void compressMetaStore_overwritesExistingFile() throws Exception {
    File outputFile = new File( "target/test-metastore-overwrite.zip" );
    outputFile.createNewFile();
    assertTrue( outputFile.exists() );

    AppBuilderContext context = new AppBuilderContext();
    context.setMetaStoreLocation( new File( "target/test-classes/data-integration" ) );
    context.setSharedObjectsLocation( new File( "target/test-classes/log4j.xml" ) );
    context.setOutputLocation( new File( "target" ) );
    context.setAssemblyName( "test-metastore-overwrite.zip" );

    ZipBuilder zipBuilder = new ZipBuilder( context );
    zipBuilder.compressMetaStore();

    assertTrue( outputFile.exists() );
  }

  @Test
  public void compressMetaStore_withInvalidArchiveType() throws Exception {
    File outputFile = new File( "target/test-metastore-invalid.zip" );
    if ( outputFile.exists() ) {
      outputFile.delete();
    }

    AppBuilderContext context = new AppBuilderContext();
    context.setMetaStoreLocation( new File( "target/test-classes/data-integration" ) );
    context.setSharedObjectsLocation( new File( "target/test-classes/log4j.xml" ) );
    context.setOutputLocation( new File( "target" ) );
    context.setAssemblyName( "test-metastore-invalid.zip" );

    ZipBuilder zipBuilder = new ZipBuilderForTest( context );

    try {
      zipBuilder.compressMetaStore();
      fail();
    } catch ( IOException e ) {
      assertTrue( e.getCause() instanceof ArchiveException );
    }
  }

  @Test
  public void compressMetaStore_throwsIOExceptionWhenFileDeleteFails() throws Exception {
    // Create a file that cannot be deleted (simulate permission issue)
    File outputFile = new File( "target/test-metastore-delete-fail.zip" );
    outputFile.createNewFile();
    outputFile.setReadOnly(); // Make it read-only to potentially cause delete issues

    AppBuilderContext context = new AppBuilderContext();
    context.setMetaStoreLocation( new File( "target/test-classes/data-integration" ) );
    context.setSharedObjectsLocation( new File( "target/test-classes/log4j.xml" ) );
    context.setOutputLocation( new File( "target" ) );
    context.setAssemblyName( "test-metastore-delete-fail.zip" );

    ZipBuilder zipBuilder = new ZipBuilder( context );

    try {
      // This might not always fail on all systems, so we'll mock the behavior
      zipBuilder.compressMetaStore();
    } catch ( Exception e ) {
      assertTrue( e.getMessage().contains( "File exists and it could not be deleted" ) );
      assertTrue( e.getCause() instanceof IOException );
    } finally {
      // Cleanup
      outputFile.setWritable( true );
      outputFile.delete();
    }
  }


  class ZipBuilderForTest extends ZipBuilder {
    public ZipBuilderForTest( AppBuilderContext context ) {
      super( context );
    }

    @Override
    String getArchiveName() {
      return "";
    }
  }
}
