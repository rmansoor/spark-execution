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

package com.pentaho.di.engine.spark.impl.accumulators;

import org.apache.spark.util.AccumulatorV2;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.engine.api.reporting.LogEntry;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

@RunWith( MockitoJUnitRunner.class )
public class CustomCollectionAccumulatorTest {

  @Mock LogEntry logEntry1;
  @Mock LogEntry logEntry2;
  @Mock LogEntry logEntry3;

  @Before
  public void setUp() throws Exception {
  }

  @Test
  public void testIsZero() {
    CustomCollectionAccumulator<LogEntry> ccAccum = new CustomCollectionAccumulator<>();
    assertTrue( ccAccum.isZero() );

    ccAccum.add( logEntry1 );
    assertFalse( ccAccum.isZero() );
  }

  @Test
  public void testCopyFromZeroList() {
    CustomCollectionAccumulator<LogEntry> ccAccum = new CustomCollectionAccumulator<>();
    CustomCollectionAccumulator<LogEntry> copyAccum = ccAccum.copy();
    assertTrue( copyAccum.isZero() );
    assertEquals( 0, copyAccum.value().size() );
  }

  @Test
  public void testCopyWithElements() {
    CustomCollectionAccumulator<LogEntry> ccAccum = new CustomCollectionAccumulator<>();
    ccAccum.add( logEntry1 );
    ccAccum.add( logEntry2 );
    ccAccum.add( logEntry3 );

    CustomCollectionAccumulator<LogEntry> copyAccum = ccAccum.copy();
    assertEquals( 3, copyAccum.value().size() );
    assertEquals( 0, copyAccum.value().indexOf( logEntry1 ) );
    assertEquals( 1, copyAccum.value().indexOf( logEntry2 ) );
    assertEquals( 2, copyAccum.value().indexOf( logEntry3 ) );
  }

  @Test
  public void testResetZeroList() {
    CustomCollectionAccumulator<LogEntry> ccAccum = new CustomCollectionAccumulator<>();
    assertTrue( ccAccum.isZero() );
    ccAccum.reset();
    assertTrue( ccAccum.isZero() );
  }

  @Test
  public void testResetNonEmptyList() {
    CustomCollectionAccumulator<LogEntry> ccAccum = new CustomCollectionAccumulator<>();
    ccAccum.add( logEntry1 );
    ccAccum.add( logEntry2 );
    ccAccum.add( logEntry3 );
    assertEquals( 3, ccAccum.value().size() );
    ccAccum.reset();
    assertTrue( ccAccum.isZero() );
  }

  @Test
  public void testAddElements() {
    CustomCollectionAccumulator<LogEntry> ccAccum = new CustomCollectionAccumulator<>();
    assertTrue( ccAccum.isZero() );
    ccAccum.add( logEntry1 );
    assertFalse( ccAccum.isZero() );
    assertEquals( 1, ccAccum.value().size() );
    assertEquals( ccAccum.value().get( 0 ), logEntry1 );
  }

  @Test
  public void testMerge() {
    CustomCollectionAccumulator<LogEntry> ccAccum = new CustomCollectionAccumulator<>();
    CustomCollectionAccumulator<LogEntry> ccAccumToMerge1 = new CustomCollectionAccumulator<>();
    CustomCollectionAccumulator<LogEntry> ccAccumToMerge2 = new CustomCollectionAccumulator<>();

    ccAccumToMerge1.add( logEntry1 );
    ccAccumToMerge2.add( logEntry2 );
    ccAccumToMerge2.add( logEntry3 );

    ccAccum.merge( ccAccumToMerge1 );
    assertEquals( 1, ccAccum.value().size() );
    assertEquals( ccAccum.value().get( 0 ), logEntry1 );
    ccAccum.merge( ccAccumToMerge2 );
    assertEquals( 3, ccAccum.value().size() );
    assertEquals( ccAccum.value().get( 0 ), logEntry1 );
    assertEquals( ccAccum.value().get( 1 ), logEntry2 );
    assertEquals( ccAccum.value().get( 2 ), logEntry3 );
  }

  @Test
  public void testValueFromEmpty() {
    CustomCollectionAccumulator<LogEntry> ccAccum = new CustomCollectionAccumulator<>();
    assertNotNull( ccAccum.value() );
    assertEquals( 0, ccAccum.value().size() );
  }

  @Test
  public void testCopyReset() {
    CustomCollectionAccumulator<LogEntry> ccAccum = new CustomCollectionAccumulator<>();
    ccAccum.add( logEntry1 );
    ccAccum.add( logEntry2 );
    ccAccum.add( logEntry3 );

    CustomCollectionAccumulator<LogEntry> copyAccum = ccAccum.copyReset();
    assertTrue( ccAccum.isZero() );
    assertEquals( 3, copyAccum.value().size() );
    assertEquals( copyAccum.value().get( 0 ), logEntry1 );
    assertEquals( copyAccum.value().get( 1 ), logEntry2 );
    assertEquals( copyAccum.value().get( 2 ), logEntry3 );

  }

  @Test
  public void testCopyResetFromEmpty() {
    CustomCollectionAccumulator<LogEntry> ccAccum = new CustomCollectionAccumulator<>();
    CustomCollectionAccumulator<LogEntry> copyAccum = ccAccum.copyReset();
    assertTrue( ccAccum.isZero() );
    assertTrue( copyAccum.isZero() );
  }

  @Test
  public void testCopyAndReset() {
    CustomCollectionAccumulator<LogEntry> ccAccum = new CustomCollectionAccumulator<>();
    ccAccum.add( logEntry1 );
    ccAccum.add( logEntry2 );
    ccAccum.add( logEntry3 );

    AccumulatorV2<LogEntry, List<LogEntry>> copyAccum = ccAccum.copyAndReset();
    assertEquals( 3, ccAccum.value().size() );
    assertTrue( copyAccum.isZero() );
  }

}
