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

package com.pentaho.di.engine.spark.daemon.databricks;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class StagedBundlesTest {
  @Rule public TemporaryFolder temp = new TemporaryFolder();

  /** Counts stage and removeStale calls; no HTTP. */
  static class CountingStager extends ArtifactStager {
    final List<String> calls = new ArrayList<>();
    boolean failRemoval;

    CountingStager() {
      super( null, "/Volumes/main/pdi/artifacts", DEFAULT_PART_BYTES, Clock.systemUTC() );
    }

    @Override public StagedBundle stage( Path bundleZip, Path driverJar ) {
      calls.add( "stage" );
      return new StagedBundle( "key" + calls.size(), "/Volumes/main/pdi/artifacts/bundles/key" + calls.size(), 7, 100 );
    }

    @Override public List<String> removeStale( String keepKey, Duration maxAge ) throws IOException {
      calls.add( "removeStale " + keepKey + " " + maxAge.toDays() );
      if ( failRemoval ) {
        throw new IOException( "HTTP 403 PERMISSION_DENIED" );
      }
      return List.of();
    }
  }

  @Test
  public void stagesOnceAndAgainOnlyWhenTheBundleChanges() throws IOException {
    Path bundle = Files.writeString( temp.getRoot().toPath().resolve( "b.zip" ), "bundle" );
    Path jar = Files.writeString( temp.getRoot().toPath().resolve( "d.jar" ), "jar" );
    CountingStager stager = new CountingStager();
    StagedBundles bundles = new StagedBundles( stager, bundle, jar, Duration.ofDays( 7 ) );

    ArtifactStager.StagedBundle first = bundles.get();
    assertSame( first, bundles.get() );
    assertEquals( List.of( "stage", "removeStale key1 7" ), stager.calls );

    Files.writeString( bundle, "bundle with another plugin" );
    Files.setLastModifiedTime( bundle, FileTime.fromMillis( Files.getLastModifiedTime( bundle ).toMillis() + 5000 ) );
    assertEquals( "key3", bundles.get().getKey() );
    assertEquals( List.of( "stage", "removeStale key1 7", "stage", "removeStale key3 7" ), stager.calls );
  }

  @Test
  public void aFailedCleanUpDoesNotStopTheRun() throws IOException {
    Path bundle = Files.writeString( temp.getRoot().toPath().resolve( "b.zip" ), "bundle" );
    Path jar = Files.writeString( temp.getRoot().toPath().resolve( "d.jar" ), "jar" );
    CountingStager stager = new CountingStager();
    stager.failRemoval = true;
    assertEquals( "key1", new StagedBundles( stager, bundle, jar, Duration.ofDays( 7 ) ).get().getKey() );
  }

  @Test
  public void aMissingBundleNamesTheFile() {
    Path jar = temp.getRoot().toPath().resolve( "d.jar" );
    try {
      new StagedBundles( new CountingStager(), temp.getRoot().toPath().resolve( "missing.zip" ), jar,
        Duration.ofDays( 7 ) ).get();
      fail( "expected an IOException" );
    } catch ( IOException e ) {
      assertTrue( e.getMessage(), e.getMessage().contains( "missing.zip is missing" ) );
    }
  }
}
