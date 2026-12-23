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

package com.pentaho.di.engine.spark.util;


import org.junit.Test;

import java.io.Serializable;
import java.util.HashMap;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.fail;

public class ObjectStringSerializerTest {

  @Test
  public void testRoundTrip() {
    HashMap<Integer, String> testMap = new HashMap<>();
    testMap.put( 1, "foo" );
    testMap.put( 2, "bar" );

    HashMap<Integer, String> deserialized = ObjectStringSerializer.deser( ObjectStringSerializer.ser( testMap ) );
    assertThat( testMap, equalTo( deserialized ) );
  }

  @Test
  public void testInvalidDeserialization() {
    try {
      ObjectStringSerializer.deser( "foobar" );
      fail( "Should have thrown" );
    } catch ( Exception e ) {
      assertThat( e.getMessage(), containsString( "Failed to deserialize" ) );
    }
  }

  @Test
  public void testInvalidSerialization() {
    try {
      ObjectStringSerializer.ser( new NotReallySerializable() );
      fail( "Should have thrown" );
    } catch ( Exception e ) {
      assertThat( e.getMessage(), containsString( "Failed to serialize" ) );
    }
  }

  class NotReallySerializable implements Serializable {
    // containing class is not serializable
  }
}
