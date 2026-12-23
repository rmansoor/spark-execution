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
import org.junit.Before;
import org.junit.Test;

import java.io.File;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Created by rfellows on 4/19/17.
 */
public class AppBuilderContextTest {
  AppBuilderContext context;

  @Before
  public void setUp() throws Exception {
    context = new AppBuilderContext();
  }

  @Test
  public void test_isValid() throws Exception {
    assertFalse( context.isValid() );

    context.setPdiLocation( new File( "target/test-classes/data-integration" ) );
    context.setOutputLocation( new File( "target" ) );
    context.excludePlugin( "plugin" );
    assertTrue( context.isValid() );
  }

  @Test
  public void test_copy() throws Exception {
    context.setPdiLocation( new File( "target/test-classes/data-integration" ) );
    context.setOutputLocation( new File( "target" ) );
    context.excludePlugin( "plugin" );
    AppBuilderContext copy = context.copy( "copy.zip" );
    assertNotSame( context, copy );
    assertEquals( "copy.zip", copy.getAssemblyName() );
    assertEquals( context.getPdiLocation().getPath(), copy.getPdiLocation().getPath() );
    assertEquals( context.getOutputLocation().getPath(), copy.getOutputLocation().getPath() );
    Sets.SetView<String> pluginsDiff =
      Sets.symmetricDifference( context.getPluginExclusions(), context.getPluginExclusions() );
    assertTrue( pluginsDiff.isEmpty() );
  }

  @Test
  public void getMetaStoreLocationReturnsNullWhenNotSet() {
    assertNull( context.getMetaStoreLocation() );
  }

  @Test
  public void getMetaStoreLocationReturnsSetValue() {
    File metaStoreLocation = new File( "target/meta-store" );
    context.setMetaStoreLocation( metaStoreLocation );
    assertEquals( metaStoreLocation, context.getMetaStoreLocation() );
  }

  @Test
  public void setMetaStoreLocationUpdatesValue() {
    File initialLocation = new File( "target/initial-meta-store" );
    File updatedLocation = new File( "target/updated-meta-store" );
    context.setMetaStoreLocation( initialLocation );
    assertEquals( initialLocation, context.getMetaStoreLocation() );
    context.setMetaStoreLocation( updatedLocation );
    assertEquals( updatedLocation, context.getMetaStoreLocation() );
  }

  @Test
  public void getSharedObjectsLocationReturnsNullWhenNotSet() {
    assertNull( context.getSharedObjectsLocation() );
  }

  @Test
  public void getSharedObjectsLocationReturnsSetValue() {
    File sharedObjectsLocation = new File( "target/shared.xml" );
    context.setSharedObjectsLocation( sharedObjectsLocation );
    assertEquals( sharedObjectsLocation, context.getSharedObjectsLocation() );
  }

  @Test
  public void setSharedObjectsLocationUpdatesValue() {
    File initialLocation = new File( "target/initial.xml" );
    File updatedLocation = new File( "target/updated.xml" );
    context.setSharedObjectsLocation( initialLocation );
    assertEquals( initialLocation, context.getSharedObjectsLocation() );
    context.setSharedObjectsLocation( updatedLocation );
    assertEquals( updatedLocation, context.getSharedObjectsLocation() );
  }

}
