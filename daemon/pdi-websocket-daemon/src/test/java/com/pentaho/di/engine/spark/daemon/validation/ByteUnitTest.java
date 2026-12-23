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

package com.pentaho.di.engine.spark.daemon.validation;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Unit tests for ByteUnit enum
 */
public class ByteUnitTest {

  @Test
  public void testEnumValues() {
    // Test that all expected enum values exist
    assertEquals( 6, ByteUnit.values().length );

    // Test enum value names
    assertEquals( "BYTE", ByteUnit.BYTE.name() );
    assertEquals( "KIB", ByteUnit.KIB.name() );
    assertEquals( "MIB", ByteUnit.MIB.name() );
    assertEquals( "GIB", ByteUnit.GIB.name() );
    assertEquals( "TIB", ByteUnit.TIB.name() );
    assertEquals( "PIB", ByteUnit.PIB.name() );
  }

  @Test
  public void testMultiplierValues() {
    // Test conversions that reveal the actual multiplier values
    // Converting 1 unit to bytes should give us the multiplier
    assertEquals( 1L, ByteUnit.BYTE.convertTo( 1L, ByteUnit.BYTE ) );
    assertEquals( 1024L, ByteUnit.KIB.convertTo( 1L, ByteUnit.BYTE ) );
    assertEquals( 1048576L, ByteUnit.MIB.convertTo( 1L, ByteUnit.BYTE ) );
    assertEquals( 1073741824L, ByteUnit.GIB.convertTo( 1L, ByteUnit.BYTE ) );
    assertEquals( 1099511627776L, ByteUnit.TIB.convertTo( 1L, ByteUnit.BYTE ) );
    assertEquals( 1125899906842624L, ByteUnit.PIB.convertTo( 1L, ByteUnit.BYTE ) );
  }

  @Test
  public void testConvertToSameUnit() {
    // Converting to the same unit should return the same value
    assertEquals( 100L, ByteUnit.BYTE.convertTo( 100L, ByteUnit.BYTE ) );
    assertEquals( 50L, ByteUnit.KIB.convertTo( 50L, ByteUnit.KIB ) );
    assertEquals( 25L, ByteUnit.MIB.convertTo( 25L, ByteUnit.MIB ) );
    assertEquals( 10L, ByteUnit.GIB.convertTo( 10L, ByteUnit.GIB ) );
    assertEquals( 5L, ByteUnit.TIB.convertTo( 5L, ByteUnit.TIB ) );
    assertEquals( 2L, ByteUnit.PIB.convertTo( 2L, ByteUnit.PIB ) );
  }

  @Test
  public void testConvertToLargerUnit() {
    // Test converting to larger units (from smaller to larger)
    // 1024 bytes = 1 KiB
    assertEquals( 1L, ByteUnit.BYTE.convertTo( 1024L, ByteUnit.KIB ) );
    // 1024 KiB = 1 MiB
    assertEquals( 1L, ByteUnit.KIB.convertTo( 1024L, ByteUnit.MIB ) );
    // 1024 MiB = 1 GiB
    assertEquals( 1L, ByteUnit.MIB.convertTo( 1024L, ByteUnit.GIB ) );
    // 1024 GiB = 1 TiB
    assertEquals( 1L, ByteUnit.GIB.convertTo( 1024L, ByteUnit.TIB ) );
    // 1024 TiB = 1 PiB
    assertEquals( 1L, ByteUnit.TIB.convertTo( 1024L, ByteUnit.PIB ) );

    // Test with non-exact divisions
    assertEquals( 2L, ByteUnit.KIB.convertTo( 2048L, ByteUnit.MIB ) );
    assertEquals( 0L, ByteUnit.KIB.convertTo( 512L, ByteUnit.MIB ) ); // 512 KiB < 1 MiB
  }

  @Test
  public void testConvertToSmallerUnit() {
    // Test converting to smaller units (from larger to smaller)
    // 1 KiB = 1024 bytes
    assertEquals( 1024L, ByteUnit.KIB.convertTo( 1L, ByteUnit.BYTE ) );
    // 1 MiB = 1024 KiB
    assertEquals( 1024L, ByteUnit.MIB.convertTo( 1L, ByteUnit.KIB ) );
    // 1 GiB = 1024 MiB
    assertEquals( 1024L, ByteUnit.GIB.convertTo( 1L, ByteUnit.MIB ) );
    // 1 TiB = 1024 GiB
    assertEquals( 1024L, ByteUnit.TIB.convertTo( 1L, ByteUnit.GIB ) );
    // 1 PiB = 1024 TiB
    assertEquals( 1024L, ByteUnit.PIB.convertTo( 1L, ByteUnit.TIB ) );

    // Test with larger values
    assertEquals( 2048L, ByteUnit.KIB.convertTo( 2L, ByteUnit.BYTE ) );
    assertEquals( 3072L, ByteUnit.MIB.convertTo( 3L, ByteUnit.KIB ) );
  }

  @Test
  public void testConvertFromSameUnit() {
    // Converting from the same unit should return the same value
    assertEquals( 100L, ByteUnit.BYTE.convertFrom( 100L, ByteUnit.BYTE ) );
    assertEquals( 50L, ByteUnit.KIB.convertFrom( 50L, ByteUnit.KIB ) );
    assertEquals( 25L, ByteUnit.MIB.convertFrom( 25L, ByteUnit.MIB ) );
  }

  @Test
  public void testConvertFromVsConvertTo() {
    // convertFrom(d, u) should equal u.convertTo(d, this)
    assertEquals( ByteUnit.MIB.convertFrom( 1024L, ByteUnit.KIB ),
      ByteUnit.KIB.convertTo( 1024L, ByteUnit.MIB ) );
    assertEquals( ByteUnit.BYTE.convertFrom( 2L, ByteUnit.GIB ),
      ByteUnit.GIB.convertTo( 2L, ByteUnit.BYTE ) );
    assertEquals( ByteUnit.TIB.convertFrom( 1L, ByteUnit.PIB ),
      ByteUnit.PIB.convertTo( 1L, ByteUnit.TIB ) );
  }

  @Test
  public void testZeroConversion() {
    // Converting zero should always return zero
    assertEquals( 0L, ByteUnit.BYTE.convertTo( 0L, ByteUnit.PIB ) );
    assertEquals( 0L, ByteUnit.PIB.convertTo( 0L, ByteUnit.BYTE ) );
    assertEquals( 0L, ByteUnit.MIB.convertFrom( 0L, ByteUnit.KIB ) );
  }

  @Test
  public void testOneByteConversions() {
    // Test converting 1 from each unit to bytes
    assertEquals( 1L, ByteUnit.BYTE.convertTo( 1L, ByteUnit.BYTE ) );
    assertEquals( 1024L, ByteUnit.KIB.convertTo( 1L, ByteUnit.BYTE ) );
    assertEquals( 1048576L, ByteUnit.MIB.convertTo( 1L, ByteUnit.BYTE ) );
    assertEquals( 1073741824L, ByteUnit.GIB.convertTo( 1L, ByteUnit.BYTE ) );
    assertEquals( 1099511627776L, ByteUnit.TIB.convertTo( 1L, ByteUnit.BYTE ) );
    assertEquals( 1125899906842624L, ByteUnit.PIB.convertTo( 1L, ByteUnit.BYTE ) );
  }

  @Test
  public void testLargeConversions() {
    // Test some larger realistic conversions
    long gigabytes = 4L;
    long expectedBytes = 4294967296L; // 4 * 1024^3
    assertEquals( expectedBytes, ByteUnit.GIB.convertTo( gigabytes, ByteUnit.BYTE ) );

    long terabytes = 2L;
    long expectedGibFromTib = 2048L; // 2 * 1024
    assertEquals( expectedGibFromTib, ByteUnit.TIB.convertTo( terabytes, ByteUnit.GIB ) );
  }

  @Test
  public void testConversionOverflow() {
    // This should cause an overflow and throw an exception
    // Converting a very large number from PIB to BYTE should overflow
    assertThrows( IllegalArgumentException.class, () -> ByteUnit.PIB.convertTo( Long.MAX_VALUE, ByteUnit.BYTE ) );
  }

  @Test
  public void testConversionOverflowTIBtoByte() {
    // Another overflow test - this should trigger the overflow check
    assertThrows( IllegalArgumentException.class,
      () -> ByteUnit.TIB.convertTo( Long.MAX_VALUE / 1000000L, ByteUnit.BYTE ) );
  }

  @Test
  public void testConversionNearLongMaxValue() {
    // Test conversions that are close to but don't exceed Long.MAX_VALUE
    long maxSafeValue = Long.MAX_VALUE / 1024L;

    // This should work without throwing an exception
    long result = ByteUnit.KIB.convertTo( maxSafeValue, ByteUnit.BYTE );
    assertTrue( result > 0 );
    assertEquals( maxSafeValue * 1024L, result );
  }

  @Test
  public void testNegativeValues() {
    // Test that negative values are handled (though they may not make sense semantically)
    assertEquals( -1024L, ByteUnit.KIB.convertTo( -1L, ByteUnit.BYTE ) );
    assertEquals( -1L, ByteUnit.BYTE.convertTo( -1024L, ByteUnit.KIB ) );
  }

  @Test
  public void testChainedConversions() {
    // Test converting through multiple units
    long originalValue = 1L;

    // 1 GiB -> bytes -> KiB -> MiB -> GiB should return 1
    long bytesFromGib = ByteUnit.GIB.convertTo( originalValue, ByteUnit.BYTE );
    long kibFromBytes = ByteUnit.BYTE.convertTo( bytesFromGib, ByteUnit.KIB );
    long mibFromKib = ByteUnit.KIB.convertTo( kibFromBytes, ByteUnit.MIB );
    long gibFromMib = ByteUnit.MIB.convertTo( mibFromKib, ByteUnit.GIB );

    assertEquals( originalValue, gibFromMib );
  }

  @Test
  public void testDecimalLikeConversions() {
    // Test non-standard conversions with decimal-like values

    // 3.7 GB converts to MB
    // Since we're working with long values, we'll simulate 3.7 GB as 3788 MB (3.7 * 1024)
    long gb37AsMb = 3788L; // approximately 3.7 GiB expressed as MiB
    long gb37AsBytes = ByteUnit.MIB.convertTo( gb37AsMb, ByteUnit.BYTE );
    long gb37BackToMb = ByteUnit.BYTE.convertTo( gb37AsBytes, ByteUnit.MIB );
    assertEquals( 3788L, gb37BackToMb );

    // Alternative calculation: 3 GiB + 0.7 * 1024 MiB = 3 * 1024 + 717 = 3789 MiB
    long gb37Direct = ByteUnit.GIB.convertTo( 3L, ByteUnit.MIB ) + 717L;
    assertEquals( 3789L, gb37Direct );

    // 0.6 GB converts to KB
    // 0.6 GiB = approximately 614 MiB, convert to KiB
    long gb06AsMb = 614L; // approximately 0.6 GiB expressed as MiB
    long gb06AsKb = ByteUnit.MIB.convertTo( gb06AsMb, ByteUnit.KIB );
    assertEquals( 628736L, gb06AsKb ); // 614 * 1024 = 628736 KiB

    // Additional non-standard tests for more coverage

    // 2.5 GiB to MiB (2.5 * 1024 = 2560 MiB)
    long gib25AsMib = 2560L;
    long gib25Bytes = ByteUnit.MIB.convertTo( gib25AsMib, ByteUnit.BYTE );
    long gib25BackToMib = ByteUnit.BYTE.convertTo( gib25Bytes, ByteUnit.MIB );
    assertEquals( 2560L, gib25BackToMib );

    // 1.5 TiB to GiB (1.5 * 1024 = 1536 GiB)
    long tib15AsGib = 1536L;
    long tib15Bytes = ByteUnit.GIB.convertTo( tib15AsGib, ByteUnit.BYTE );
    long tib15BackToGib = ByteUnit.BYTE.convertTo( tib15Bytes, ByteUnit.GIB );
    assertEquals( 1536L, tib15BackToGib );

    // 0.75 GiB to KiB (0.75 * 1024 * 1024 = 786432 KiB)
    long gib075AsMib = 768L; // 0.75 * 1024 = 768 MiB
    long gib075ToKib = ByteUnit.MIB.convertTo( gib075AsMib, ByteUnit.KIB );
    assertEquals( 786432L, gib075ToKib ); // 768 * 1024 = 786432

    // 4.25 GiB to bytes
    long gib425AsMib = 4352L; // 4.25 * 1024 = 4352 MiB
    long gib425ToBytes = ByteUnit.MIB.convertTo( gib425AsMib, ByteUnit.BYTE );
    assertEquals( 4563402752L, gib425ToBytes ); // 4352 * 1048576 = 4563402752
  }
}
