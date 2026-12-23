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

import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.Const;

import java.io.File;
import java.util.function.Supplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class SparkDriverAssemblyTest {

  @Mock
  private AppBuilderContext mockContext;

  @Mock
  private Supplier<File> mockMetastoreFileSupplier;

  @Mock
  private Supplier<File> mockSharedObjectFileSupplier;

  @Mock
  private File mockMetastoreFile;

  private SparkDriverAssembly sparkDriverAssembly;

  @Before
  public void setUp() {
    sparkDriverAssembly = new SparkDriverAssembly( mockContext, mockMetastoreFileSupplier, mockSharedObjectFileSupplier );
  }

  @Test
  public void testGetDefaultMetastoreUserHomeDirectory_ReturnsCorrectPath() {
    Supplier<File> supplier = sparkDriverAssembly.getDefaultMetastoreUserHomeDirectory();
    File result = supplier.get();

    assertNotNull( "Supplier should not be null", supplier );
    assertNotNull( "Result file should not be null", result );

    String expectedPath = Const.getUserHomeDirectory() + File.separator + ".pentaho";
    assertEquals( "Path should match expected metastore location", expectedPath, result.getAbsolutePath() );
    assertTrue( "Path should end with .pentaho", result.getAbsolutePath().endsWith( ".pentaho" ) );
  }

  @Test
  public void testGetMetastoreLocation_WithValidSupplier() {
    when( mockMetastoreFileSupplier.get() ).thenReturn( mockMetastoreFile );
    File result = sparkDriverAssembly.getMetastoreLocation();

    assertSame( "Should return the file from the supplier", mockMetastoreFile, result );
  }

  @Test
  public void testGetMetastoreLocation_WithNullSupplier() {
    SparkDriverAssembly assemblyWithNullSupplier = new SparkDriverAssembly( mockContext, null, null );
    File result = assemblyWithNullSupplier.getMetastoreLocation();

    assertNotNull( "Result should not be null", result );
    String expectedPath = Const.getUserHomeDirectory() + File.separator + ".pentaho";
    assertEquals( "Should return default metastore location", expectedPath, result.getAbsolutePath() );
  }

  @Test
  public void testGetMetastoreLocation_WithSupplierReturningNull() {
    when( mockMetastoreFileSupplier.get() ).thenReturn( null );
    File result = sparkDriverAssembly.getMetastoreLocation();

    assertNotNull( "Result should not be null", result );
    String expectedPath = Const.getUserHomeDirectory() + File.separator + ".pentaho";
    assertEquals( "Should return default metastore location when supplier returns null",
      expectedPath, result.getAbsolutePath() );
  }

  @Test
  public void testGetDefaultMetastoreUserHomeDirectory_CreatesValidPath() {
    Supplier<File> supplier = sparkDriverAssembly.getDefaultMetastoreUserHomeDirectory();
    File result = supplier.get();

    assertNotNull( "File should not be null", result );
    assertTrue( "Path should be absolute", result.isAbsolute() );
    assertEquals( "Parent should be user home directory",
      Const.getUserHomeDirectory(), result.getParent() );
    assertEquals( "Directory name should be .pentaho", ".pentaho", result.getName() );
  }


  @Test
  public void testGetDefaultSharedObjectsLocation_ReturnsCorrectPath() {
    Supplier<File> supplier = sparkDriverAssembly.getDefaultSharedObjectsFile();
    File result = supplier.get();

    assertNotNull( "Supplier should not be null", supplier );
    assertNotNull( "Result file should not be null", result );

    String expectedPath = Const.getUserHomeDirectory() + File.separator + ".kettle" + File.separator + "shared.xml";
    assertEquals( "Path should match expected shared object location", expectedPath, result.getAbsolutePath() );
    assertTrue( "Path should end with shared.xml", result.getAbsolutePath().endsWith( "shared.xml" ) );
  }

  @Test
  public void testGetSharedObjectsLocation_WithValidSupplier() {
    when( mockSharedObjectFileSupplier.get() ).thenReturn( mockMetastoreFile );
    File result = sparkDriverAssembly.getSharedObjectsLocation();

    assertSame( "Should return the file from the supplier", mockMetastoreFile, result );
  }

  @Test
  public void testGetSharedObjectsLocation_WithNullSupplier() {
    SparkDriverAssembly assemblyWithNullSupplier = new SparkDriverAssembly( mockContext, null, null );
    File result = assemblyWithNullSupplier.getSharedObjectsLocation();

    assertNotNull( "Result should not be null", result );
    String expectedPath = Const.getUserHomeDirectory() + File.separator + ".kettle" + File.separator + "shared.xml";
    assertEquals( "Should return default shared objects location", expectedPath, result.getAbsolutePath() );
  }

  @Test
  public void testGetSharedObjectsLocation_WithSupplierReturningNull() {
    when( mockSharedObjectFileSupplier.get() ).thenReturn( null );
    File result = sparkDriverAssembly.getSharedObjectsLocation();

    assertNotNull( "Result should not be null", result );
    String expectedPath = Const.getUserHomeDirectory() + File.separator + ".kettle" + File.separator + "shared.xml";
    assertEquals( "Should return default shared objects location when supplier returns null",
      expectedPath, result.getAbsolutePath() );
  }

  @Test
  public void testGetDefaultSharedObjectsLocation_CreatesValidPath() {
    Supplier<File> supplier = sparkDriverAssembly.getDefaultSharedObjectsFile();
    File result = supplier.get();

    assertNotNull( "File should not be null", result );
    assertTrue( "Path should be absolute", result.isAbsolute() );
    assertEquals( "Parent should be .kettle directory",
      Const.getUserHomeDirectory() + File.separator + ".kettle", result.getParent() );
  }
}
