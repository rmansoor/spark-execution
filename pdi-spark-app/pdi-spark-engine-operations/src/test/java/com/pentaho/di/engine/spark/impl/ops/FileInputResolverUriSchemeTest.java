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

package com.pentaho.di.engine.spark.impl.ops;

import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.ops.util.FileUtil;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.junit.Before;
import org.junit.Test;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.fileinput.text.TextFileInputMeta;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * CWDI-288: file steps must resolve Spark file-system URIs without named clusters (no hc:// or big-data plugin).
 * <p>
 * Findings, traced through {@link FileInputResolver} and {@link FileUtil}:
 * <ul>
 *   <li>A path without a scheme (for example a Unity Catalog volume path {@code /Volumes/cat/schema/vol/f.csv}, which
 *   Databricks classic compute mounts as a local path) resolves with the local Hadoop file system.</li>
 *   <li>Any other scheme (s3a, abfss, dbfs, gs) resolves with {@code FileSystem.get(uri, conf)}, so it works when
 *   Hadoop has a file-system class for the scheme, which Spark and Databricks provide.</li>
 *   <li>{@code FileUtil.translateUri} leaves these schemes unchanged. Only pvfs, hc and the PDI-internal
 *   s3/s3n forms are rewritten. hc:// needs a named-cluster provider and is not supported without one.</li>
 * </ul>
 * The remote schemes are exercised with a local-disk file system registered under each scheme, because the tests
 * cannot reach S3, ADLS or a workspace.
 */
public class FileInputResolverUriSchemeTest extends BaseSparkTest {

  /** A local-disk file system that reports another scheme and authority, to stand in for a remote store. */
  public static class FakeRemoteFileSystem extends RawLocalFileSystem {
    private URI fakeUri;

    @Override
    public void initialize( URI name, Configuration conf ) throws IOException {
      super.initialize( name, conf );
      fakeUri = URI.create( name.getScheme() + ( name.getAuthority() == null ? ":///" : "://" + name.getAuthority() ) );
    }

    @Override
    public URI getUri() {
      return fakeUri == null ? super.getUri() : fakeUri;
    }

    @Override
    public String getScheme() {
      return fakeUri == null ? super.getScheme() : fakeUri.getScheme();
    }
  }

  private Path dir;
  private Path csv;
  private Path txt;

  @Before
  public void before() throws Exception {
    super.before();
    dir = Files.createTempDirectory( "uriScheme" );
    csv = Files.createFile( dir.resolve( "data.csv" ) );
    txt = Files.createFile( dir.resolve( "notes.txt" ) );
    csv.toFile().deleteOnExit();
    txt.toFile().deleteOnExit();
    dir.toFile().deleteOnExit();
    for ( String scheme : new String[] { "s3a", "abfss", "dbfs", "gs" } ) {
      javaSparkContext.hadoopConfiguration().set( "fs." + scheme + ".impl", FakeRemoteFileSystem.class.getName() );
      javaSparkContext.hadoopConfiguration().setBoolean( "fs." + scheme + ".impl.disable.cache", true );
    }
  }

  private List<String> resolve( String path, String includeMask ) throws Exception {
    TextFileInputMeta meta = new TextFileInputMeta();
    meta.allocateFiles( 1 );
    meta.inputFiles.fileName[ 0 ] = path;
    meta.inputFiles.fileMask[ 0 ] = includeMask;
    meta.inputFiles.excludeFileMask[ 0 ] = "";
    meta.inputFiles.fileRequired[ 0 ] = "Y";
    meta.inputFiles.includeSubFolders[ 0 ] = "N";
    StepMeta stepMeta = new StepMeta();
    stepMeta.setParentTransMeta( new TransMeta() );
    meta.setParentStepMeta( stepMeta );
    return FileInputResolver.getFiles( new TransMeta(), meta, javaSparkContext );
  }

  @Test
  public void pathWithoutSchemeResolvesLocally() throws Exception {
    // same shape as /Volumes/<catalog>/<schema>/<volume>/<file> on Databricks classic compute
    List<String> files = resolve( csv.toString(), "" );
    assertEquals( 1, files.size() );
    assertTrue( files.get( 0 ), files.get( 0 ).startsWith( "file:" ) );
    assertTrue( files.get( 0 ), files.get( 0 ).endsWith( "/data.csv" ) );
  }

  @Test
  public void fileSchemeResolvesLocally() throws Exception {
    List<String> files = resolve( csv.toUri().toString(), "" );
    assertEquals( 1, files.size() );
    assertTrue( files.get( 0 ), files.get( 0 ).endsWith( "/data.csv" ) );
  }

  @Test
  public void directoryWithMaskResolvesLocally() throws Exception {
    List<String> files = resolve( dir.toString(), ".*\\.csv" );
    assertEquals( 1, files.size() );
    assertTrue( files.get( 0 ).endsWith( "/data.csv" ) );
  }

  @Test
  public void s3aResolvesThroughHadoopFileSystem() throws Exception {
    assertRemote( "s3a", "bucket" );
  }

  @Test
  public void abfssResolvesThroughHadoopFileSystem() throws Exception {
    assertRemote( "abfss", "container@account.dfs.core.windows.net" );
  }

  @Test
  public void dbfsResolvesThroughHadoopFileSystem() throws Exception {
    assertRemote( "dbfs", null );
  }

  @Test
  public void gsResolvesThroughHadoopFileSystem() throws Exception {
    assertRemote( "gs", "bucket" );
  }

  private void assertRemote( String scheme, String authority ) throws Exception {
    String prefix = scheme + "://" + ( authority == null ? "" : authority );
    List<String> files = resolve( prefix + dir + "/data.csv", "" );
    assertEquals( files.toString(), 1, files.size() );
    assertTrue( files.get( 0 ), files.get( 0 ).startsWith( scheme + ":" ) );
    assertTrue( files.get( 0 ), files.get( 0 ).endsWith( "/data.csv" ) );

    List<String> masked = resolve( prefix + dir, ".*\\.txt" );
    assertEquals( masked.toString(), 1, masked.size() );
    assertTrue( masked.get( 0 ), masked.get( 0 ).endsWith( "/notes.txt" ) );
  }

  @Test
  public void translateLeavesSparkSchemesUnchanged() throws Exception {
    String[] unchanged = {
      "s3a://bucket/dir/file.csv",
      "abfss://container@account.dfs.core.windows.net/dir/file.csv",
      "dbfs:/mnt/data/file.csv",
      "gs://bucket/dir/file.csv",
      "hdfs://namenode:8020/dir/file.csv",
      "/Volumes/main/default/vol/file.csv",
      "/tmp/file.csv",
      "file:///tmp/file.csv"
    };
    for ( String uri : unchanged ) {
      assertEquals( uri, FileUtil.translateUri( uri, new TransMeta() ) );
    }
  }

  @Test
  public void translateRewritesPdiInternalS3Form() throws Exception {
    assertEquals( "s3n://bucket/dir/file.csv",
      FileUtil.translateUri( "s3n://s3n/bucket/dir/file.csv", new TransMeta() ) );
  }
}
