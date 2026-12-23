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

package com.pentaho.di.engine.spark.configuration.impl;

import org.junit.Before;
import org.junit.Test;
import org.pentaho.di.core.gui.AreaOwner;
import org.pentaho.di.core.gui.GCInterface;
import org.pentaho.di.core.gui.Point;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.TransPainterExtension;
import org.pentaho.di.trans.step.StepMeta;

import java.util.ArrayList;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

public class SparkStepCategoryIconPainterExtensionPointTest {

  private SparkStepCategoryIconPainterExtensionPoint extensionPoint;
  private LogChannelInterface log;
  private TransPainterExtension extension;
  private StepMeta stepMeta;

  @Before
  public void setUp() {
    extensionPoint = new SparkStepCategoryIconPainterExtensionPoint();
    log = mock( LogChannelInterface.class );
    extension = mock( TransPainterExtension.class );
    extension.transMeta = mock( TransMeta.class );
    extension.stepMeta = mock( StepMeta.class );
    extension.gc = mock( GCInterface.class );
    extension.areaOwners = new ArrayList<>();
    extension.x1 = 100;
    extension.y1 = 200;
    extension.iconsize = 16;
    extension.offset = new Point( 0, 0 );
    stepMeta = extension.stepMeta;
  }

  @Test
  public void testSparkAwareStepDrawsSparkAwareIcon() throws Exception {
    when( stepMeta.getStepID() ).thenReturn( "GroupBy" );
    extensionPoint.callExtensionPoint( log, extension );
    verify( extension.gc ).drawImage( eq( "images/spark-aware.svg" ), any(), eq( 87 ), eq( 208 ) );
    assertEquals( 1, extension.areaOwners.size() );
    AreaOwner owner = extension.areaOwners.get( 0 );
    assertEquals( 87, owner.getArea().x );
    assertEquals( 208, owner.getArea().y );
  }

  @Test
  public void testForceCoalesceStepDrawsForceCoalesceIcon() throws Exception {
    when( stepMeta.getStepID() ).thenReturn( "XMLInputStream" );
    extensionPoint.callExtensionPoint( log, extension );
    verify( extension.gc ).drawImage( eq( "images/force-coalesce.svg" ), any(), eq( 87 ), eq( 208 ) );
    assertEquals( 1, extension.areaOwners.size() );
    AreaOwner owner = extension.areaOwners.get( 0 );
    assertEquals( 87, owner.getArea().x );
    assertEquals( 208, owner.getArea().y );
  }

  @Test
  public void testNonSparkStepDrawsNoIcon() throws Exception {
    when( stepMeta.getStepID() ).thenReturn( "UnknownStep" );
    extensionPoint.callExtensionPoint( log, extension );
    verify( extension.gc, never() ).drawImage( any(), any(), anyInt(), anyInt() );
    assertTrue( extension.areaOwners.isEmpty() );
  }

  @Test
  public void testCallExtensionPointWithInvalidObject() throws Exception {
    extensionPoint.callExtensionPoint( log, new Object() );
    verifyNoInteractions( extension.gc );
  }
}
