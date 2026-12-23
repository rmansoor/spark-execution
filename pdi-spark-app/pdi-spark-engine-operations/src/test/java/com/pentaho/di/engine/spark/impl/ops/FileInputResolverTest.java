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

import com.google.common.collect.ImmutableList;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.hadoop.fs.FileSystem;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.variables.VariableSpace;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.fileinput.text.TextFileInputMeta;

import java.io.File;
import java.io.FileNotFoundException;
import java.net.MalformedURLException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.instanceOf;


@RunWith( MockitoJUnitRunner.class )
public class FileInputResolverTest extends BaseSparkTest {

  VariableSpace space;
  TextFileInputMeta meta;
  FileSystem fs;
  private Path tempDir;
  private Path file1;
  private Path file2;
  private Path fileWithSpaces;
  private Path fileSpecialCharacters;
  private Path childDirLevel1;
  private Path childDirLevel2;
  private Path fooTxtFile;
  private Path barCsvFile;
  private Path bazTxtFile;

  @Before
  public void before() throws Exception {
    super.before();
    tempDir = Files.createTempDirectory( "FileInputResolverTest" );

    file1 = Files.createTempFile( tempDir, "file1", "" );
    file2 = Files.createTempFile( tempDir, "file2", "" );
    fileWithSpaces = Files.createTempFile( "file white spaces", "" );
    fileSpecialCharacters = Files.createTempFile( "fileSpecialCharacter $(& !", "" );

    childDirLevel1 = Files.createTempDirectory( tempDir, "childDirLevel1" );
    childDirLevel2 = Files.createTempDirectory( childDirLevel1, "childDirLevel2" );

    fooTxtFile = Files.createTempFile( childDirLevel1, "foo", ".txt" );
    barCsvFile = Files.createTempFile( childDirLevel1, "bar", ".csv" );

    bazTxtFile = Files.createTempFile( childDirLevel2, "baz", ".txt" );

    File[] files =
      new File[] { file1.toFile(), file2.toFile(), fooTxtFile.toFile(), barCsvFile.toFile(), bazTxtFile.toFile() };
    File[] dirs =
      new File[] { childDirLevel2.toFile(), childDirLevel1.toFile(), tempDir.toFile() };

    Arrays.stream( files ).forEach( File::deleteOnExit );
    Arrays.stream( dirs ).forEach( File::deleteOnExit );

    fs = FileSystem.get( javaSparkContext.hadoopConfiguration() );
    space = new TransMeta();
  }

  @Test public void emptyList() throws FileSystemException {
    compareLegacyAndResolver( Collections.emptyList() );
  }

  @Test public void filesExactMatch() throws FileSystemException {
    List<FileEnt> testScenario = ImmutableList.<FileEnt>builder()
      .add( FileEnt.with( file1.toString(), "", "", "YES", "NO" ) )
      .add( FileEnt.with( file2.toString(), "", "", "YES", "NO" ) )
      .build();
    compareLegacyAndResolver( testScenario );
  }

  @Test public void notSubdirs() throws FileSystemException {
    compareLegacyAndResolver( ImmutableList.of(
      FileEnt.with( tempDir.toString(), ".*", "", "YES", "NO" )
    ) );
  }

  @Test public void dirSpecifiedWithNoWildcards() throws MalformedURLException, FileSystemException {
    // this test produces different results from legacy, but the resolver
    // behavior is preferable for our purposes.
    // If a dir is specified, with no include or exclude wildcards,
    // then kettle returns the directory itself, which will not resolve
    // as a file.  Not sure if this was intentional behavior in kettle,
    // because afaict that will always result in an error when the "file"
    // is read in.
    // resolver behavior is to return the files in the dir.
    meta = getTextFileMeta( ImmutableList.of(
      FileEnt.with( tempDir.toString(), "", "", "YES", "NO" )
    ) );
    List<String> files = FileInputResolver.getFiles( space, meta, javaSparkContext );
    assertThat( files,
      containsInAnyOrder( treatWindowsPath( file1.toUri().toString() ),
        treatWindowsPath( file2.toUri().toString() ) ) );
  }

  @Test public void includeRegexMatchesAndDoesnt() throws FileSystemException {
    List<FileEnt> testScenario = ImmutableList.<FileEnt>builder()
      .add( FileEnt.with( childDirLevel1.toString(), ".*.txt", "", "YES", "NO" ) )
      .add( FileEnt.with( tempDir.toString(), "", ".*file1.*", "YES", "NO" ) )
      .build();
    compareLegacyAndResolver( testScenario );
  }

  @Test public void justExcludeRegex() throws FileSystemException {
    // with subdirs
    compareLegacyAndResolver( ImmutableList.of(
      FileEnt.with( tempDir.toString(), "", ".*foo.*", "Y", "Y" )
    ) );
    // no subdirs
    compareLegacyAndResolver( ImmutableList.of(
      FileEnt.with( tempDir.toString(), "", ".*foo.*", "Y", "N" )
    ) );
  }

  @Test public void excludeEverything() throws FileSystemException {
    compareLegacyAndResolver( ImmutableList.of(
      FileEnt.with( tempDir.toString(), "", ".*", "Y", "Y" )
    ) );
  }

  @Test public void includeEveryting() throws FileSystemException {
    compareLegacyAndResolver( ImmutableList.of(
      FileEnt.with( tempDir.toString(), ".*", "", "Y", "Y" )
    ) );
  }

  @Test public void scansSubdirsExcludeFoo() throws FileSystemException {
    compareLegacyAndResolver( ImmutableList.of(
      FileEnt.with( tempDir.toString(), ".*", ".*foo.*", "Y", "Y" )
    ) );
  }

  @Test public void missingFilesNotRequired() throws FileSystemException {
    compareLegacyAndResolver( ImmutableList.of(
      FileEnt.with( "/tmp/DoesntExist", "", "", "N", "N" ),
      FileEnt.with( "/tmp/DoesntExist2", "", "", "N", "N" ),
      FileEnt.with( file1.toString(), "", "", "N", "N" ) ) );
  }

  @Test public void missingFilesRequired() {
    try {
      compareLegacyAndResolver( ImmutableList.of(
        FileEnt.with( "/tmp/DoesntExist", "", "", "Y", "N" ),
        FileEnt.with( "/tmp/DoesntExist2", "", "", "Y", "N" ),
        FileEnt.with( file1.toString(), "", "", "Y", "N" ) ) );
    } catch ( Exception e ) {
      assertThat( e.getCause(), instanceOf( FileNotFoundException.class ) );
    }
  }

  @Test public void fileWithSpecialCharacters() throws FileSystemException {
    compareLegacyAndResolver( ImmutableList.of(
      FileEnt.with( fileWithSpaces.toString(), "", "", "Y", "N" ),
      FileEnt.with( fileSpecialCharacters.toString(), "", "", "Y", "N" ) ) );
  }

  @Test public void getFilesForcingSubFolderWhenInputIsFolder() throws FileSystemException {
    compareLegacyAndResolver( ImmutableList.of(
      FileEnt.with( tempDir.toString(), ".*", "", "Y", "Y" )
    ), true );
  }

  @Test public void getFilesForcingSubFolderWhenInputIsFile() throws FileSystemException {
    compareLegacyAndResolver( ImmutableList.of(
      FileEnt.with( file1.toString(), "", "", "Y", "N" )
    ), true );
  }

  private void compareLegacyAndResolver( List<FileEnt> entries ) throws FileSystemException {
    compareLegacyAndResolver( entries, false );
  }

  private void compareLegacyAndResolver( List<FileEnt> entries, boolean forceToIncludeSubFolder )
    throws FileSystemException {
    meta = getTextFileMeta( entries );

    List<String> files = FileInputResolver.getFiles( space, meta, javaSparkContext, forceToIncludeSubFolder );
    List<String> urls =
      Arrays.stream( meta.getFileInputList( space ).getUrlStrings() )
        .map( this::treatWindowsPath )
        .collect( Collectors.toList() );

    assertThat( files, containsInAnyOrder( urls.toArray() ) );
  }

  private TextFileInputMeta getTextFileMeta( List<FileEnt> entries ) {
    meta = new TextFileInputMeta();
    meta.allocateFiles( entries.size() );
    IntStream.range( 0, entries.size() )
      .forEach( i -> {
        meta.inputFiles.fileName[ i ] = entries.get( i ).path;
        meta.inputFiles.includeSubFolders[ i ] = entries.get( i ).subdirs;
        meta.inputFiles.fileMask[ i ] = entries.get( i ).includeRegex;
        meta.inputFiles.excludeFileMask[ i ] = entries.get( i ).excludeRegex;
        meta.inputFiles.fileRequired[ i ] = entries.get( i ).req;
      } );

    StepMeta stepMeta = new StepMeta();
    stepMeta.setParentTransMeta( new TransMeta() );
    meta.setParentStepMeta( stepMeta );
    return meta;
  }

  private String treatWindowsPath( String filePath ) {
    //windows path
    if ( filePath != null && filePath.indexOf( "\\" ) > -1 ) {
      filePath = filePath.replace( "\\", "/" );
      filePath = filePath.replace( "C:", "" );
    }
    return filePath;
  }

  static class FileEnt {
    String path;
    String includeRegex;
    String excludeRegex;
    String req;
    String subdirs;

    public FileEnt( String path, String includeRegex, String excludeRegex, String req, String subdirs ) {
      this.path = path;
      this.includeRegex = includeRegex;
      this.excludeRegex = excludeRegex;
      this.req = req;
      this.subdirs = subdirs;
    }

    static FileEnt with( String path, String includeRegex, String excludeRegex, String req, String subdirs ) {
      return new FileEnt( path, includeRegex, excludeRegex, req, subdirs );
    }

  }
}
