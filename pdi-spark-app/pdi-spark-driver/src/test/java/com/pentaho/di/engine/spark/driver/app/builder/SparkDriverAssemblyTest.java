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

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Collections;
import java.util.List;
import java.util.zip.ZipFile;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The metastore zip contains only what is passed with --metaStoreLocation and --sharedObjectsLocation.
 */
public class SparkDriverAssemblyTest {

  @Rule
  public TemporaryFolder tmp = new TemporaryFolder();

  @Test
  public void withoutOptionsNothingIsSelected() {
    SparkDriverAssembly assembly = new SparkDriverAssembly( new AppBuilderContext(), () -> null, () -> null );
    assertNull( assembly.getMetastoreLocation() );
    assertNull( assembly.getSharedObjectsLocation() );
    SparkDriverAssembly noSuppliers = new SparkDriverAssembly( new AppBuilderContext(), null, null );
    assertNull( noSuppliers.getMetastoreLocation() );
    assertNull( noSuppliers.getSharedObjectsLocation() );
  }

  @Test
  public void givenLocationsAreUsed() throws IOException {
    File meta = tmp.newFolder( "my-meta" );
    File shared = tmp.newFile( "conn.xml" );
    SparkDriverAssembly assembly = new SparkDriverAssembly( new AppBuilderContext(), () -> meta, () -> shared );
    assertSame( meta, assembly.getMetastoreLocation() );
    assertSame( shared, assembly.getSharedObjectsLocation() );
  }

  @Test
  public void withoutOptionsTheMetastoreZipHoldsOnlyAnEmptyMetastore() throws IOException {
    assertEquals( Collections.singletonList( ".pentaho/" ), build( null, null ) );
  }

  @Test
  public void givenMetastoreAndSharedObjectsArePackedUnderFixedNames() throws IOException {
    File meta = tmp.newFolder( "custom-name" );
    File runConfigs = new File( meta, "metastore/pentaho/Run" );
    assertTrue( runConfigs.mkdirs() );
    Files.writeString( new File( runConfigs, "a.xml" ).toPath(), "<a/>" );
    File shared = tmp.newFile( "somewhere-shared.xml" );
    Files.writeString( shared.toPath(), "<sharedobjects/>", StandardCharsets.UTF_8 );

    List<String> entries = build( meta, shared );

    assertEquals( List.of( ".pentaho/", ".pentaho/metastore/pentaho/Run/a.xml", ".kettle/shared.xml" ), entries );
  }

  @Test
  public void aMissingGivenLocationFails() {
    File missing = new File( tmp.getRoot(), "nope" );
    assertThrows( IOException.class, () -> build( missing, null ) );
    assertThrows( IOException.class, () -> build( null, missing ) );
  }

  /** Builds the assembly from a minimal data-integration folder and returns the metastore zip's entries. */
  private List<String> build( File meta, File shared ) throws IOException {
    File di = new File( tmp.getRoot(), "pdi-" + System.nanoTime() + "/data-integration" );
    assertTrue( new File( di, "lib" ).mkdirs() );
    Files.writeString( new File( di, "lib/x.jar" ).toPath(), "x" );
    File out = tmp.newFolder();
    AppBuilderContext context = new AppBuilderContext();
    context.setPdiLocation( di );
    context.setOutputLocation( out );
    SparkDriverAssembly assembly = new SparkDriverAssembly( context, () -> meta, () -> shared );
    assembly.build();
    List<String> packed = assembly.getPackedMetaStoreEntries();
    // the driver zip carries the same metastore zip
    try ( ZipFile driver = new ZipFile( new File( out, AppBuilderContext.DEFAULT_ASSEMBLY_NAME ) ) ) {
      assertTrue( driver.getEntry( "pdi-spark-metastore.zip" ) != null );
      File metaZip = new File( out, "m.zip" );
      Files.copy( driver.getInputStream( driver.getEntry( "pdi-spark-metastore.zip" ) ), metaZip.toPath() );
      try ( ZipFile zip = new ZipFile( metaZip ) ) {
        List<String> names = Collections.list( zip.entries() ).stream().map( e -> e.getName() )
          .collect( java.util.stream.Collectors.toList() );
        assertEquals( packed, names );
      }
    }
    return packed;
  }
}
