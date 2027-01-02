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

package com.crosswalkdata.di.engine.spark.driver;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;

public class DriverLogCopierTest {
  @Rule
  public TemporaryFolder tmp = new TemporaryFolder();

  @Test
  public void theLogFilesAreCopiedAndRecopiedWhenTheyGrow() throws Exception {
    Path src = tmp.newFolder( "logs" ).toPath();
    Path dst = tmp.getRoot().toPath().resolve( "volume/run-1" );
    Files.writeString( src.resolve( "log4j-active.log" ), "first line\n" );
    Files.writeString( src.resolve( "stderr" ), "err\n" );
    try ( DriverLogCopier copier = new DriverLogCopier( src, dst, 3600 ) ) {
      assertEquals( "log4j-active.log and stderr (no stdout yet)", 2, copier.copyNow() );
      assertEquals( "first line\n", Files.readString( dst.resolve( "log4j-active.log" ) ) );
      assertFalse( Files.exists( dst.resolve( "stdout" ) ) );
      Files.writeString( src.resolve( "log4j-active.log" ), "first line\nsecond line\n" );
    }
    // close() copies once more
    assertEquals( "first line\nsecond line\n", Files.readString( dst.resolve( "log4j-active.log" ) ) );
  }

  @Test
  public void aPeriodicCopyHappensWithoutBeingAsked() throws Exception {
    Path src = tmp.newFolder( "logs2" ).toPath();
    Path dst = tmp.getRoot().toPath().resolve( "volume/run-2" );
    Files.writeString( src.resolve( "stdout" ), "out\n" );
    try ( DriverLogCopier ignored = new DriverLogCopier( src, dst, 1 ) ) {
      for ( int i = 0; i < 50 && !Files.exists( dst.resolve( "stdout" ) ); i++ ) {
        Thread.sleep( 100 );
      }
      assertEquals( "out\n", Files.readString( dst.resolve( "stdout" ) ) );
    }
  }

  @Test
  public void notConfiguredMeansNoCopier() {
    assertNull( DriverLogCopier.startIfConfigured( null ) );
    assertNull( DriverLogCopier.startIfConfigured( " " ) );
  }

  @Test
  public void theCopiesCanGoThroughAHadoopFileSystem() throws Exception {
    Path src = tmp.newFolder( "logs3" ).toPath();
    Path dst = tmp.getRoot().toPath().resolve( "hadoop/run-3" );
    Files.writeString( src.resolve( "log4j-active.log" ), "through hadoop\n" );
    org.apache.hadoop.fs.FileSystem local = org.apache.hadoop.fs.FileSystem.getLocal(
      new org.apache.hadoop.conf.Configuration() );
    DriverLogCopier.Sink sink = DriverLogCopier.hadoop( local, new org.apache.hadoop.fs.Path( dst.toUri() ) );
    try ( DriverLogCopier copier = new DriverLogCopier( src, dst.toString(), sink, 3600 ) ) {
      assertEquals( 1, copier.copyNow() );
    }
    assertEquals( "through hadoop\n", Files.readString( dst.resolve( "log4j-active.log" ) ) );
  }

  @Test
  public void withoutASparkSessionAVolumePathIsALocalFolder() throws Exception {
    Path dst = tmp.getRoot().toPath().resolve( "plain" );
    Path src = tmp.newFolder( "logs4" ).toPath();
    Files.writeString( src.resolve( "stdout" ), "x" );
    DriverLogCopier.sinkFor( dst.toString() ).write( "stdout", src.resolve( "stdout" ) );
    assertEquals( "x", Files.readString( dst.resolve( "stdout" ) ) );
  }
}
