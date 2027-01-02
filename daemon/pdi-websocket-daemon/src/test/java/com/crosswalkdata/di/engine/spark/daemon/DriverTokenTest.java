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

package com.crosswalkdata.di.engine.spark.daemon;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class DriverTokenTest {
  @Rule
  public TemporaryFolder tmp = new TemporaryFolder();

  @Test
  public void noReferenceMeansNoTokenRequired() {
    assertNull( DriverToken.expected( null ) );
    assertNull( DriverToken.expected( "  " ) );
  }

  @Test
  public void theTokenIsReadFromAFileReferenceEachTime() throws Exception {
    File f = tmp.newFile( "token" );
    Files.writeString( f.toPath(), "first-value\n" );
    assertEquals( "first-value", DriverToken.expected( "file:" + f ) );
    Files.writeString( f.toPath(), "rotated-value" );
    assertEquals( "a rotated value is picked up", "rotated-value", DriverToken.expected( "file:" + f ) );
  }

  @Test
  public void onlyTheSameTokenMatches() {
    assertTrue( DriverToken.matches( "abc123", "abc123" ) );
    assertTrue( DriverToken.matches( "abc123", " abc123 " ) );
    assertFalse( DriverToken.matches( "abc123", "abc124" ) );
    assertFalse( DriverToken.matches( "abc123", "abc12" ) );
    assertFalse( DriverToken.matches( "abc123", null ) );
    assertFalse( DriverToken.matches( null, "abc123" ) );
  }

  @Test
  public void theHeaderIsFoundInAnyCase() {
    assertEquals( "t", DriverToken.presented( Map.of( "x-pdi-driver-token", List.of( "t" ) ) ) );
    assertEquals( "t", DriverToken.presented( Map.of( "X-PDI-Driver-Token", List.of( "t" ) ) ) );
    assertNull( DriverToken.presented( Map.of( "Authorization", List.of( "Bearer t" ) ) ) );
    assertNull( DriverToken.presented( null ) );
  }
}
