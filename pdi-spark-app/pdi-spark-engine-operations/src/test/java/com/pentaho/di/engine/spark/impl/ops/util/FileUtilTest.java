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

package com.pentaho.di.engine.spark.impl.ops.util;

import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.hadoop.conf.Configuration;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.MockitoAnnotations;
import org.pentaho.di.base.AbstractMeta;
import org.pentaho.di.connections.vfs.provider.ConnectionFileObject;
import org.pentaho.di.core.exception.KettleFileException;
import org.pentaho.di.core.vfs.AliasedFileObject;
import org.pentaho.di.core.vfs.KettleVFS;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.metastore.api.IMetaStore;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.util.Arrays;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;


public class FileUtilTest {

  // maps with uri->expectedUriTranslation
  // general translations
  protected String[][] s3UriTranslations = new String[][] {
    // general translations
    { "s3n://s3n/bucket1/object1", "s3n://bucket1/object1" },
    { "s3://s3/bucket1/object1", "s3://bucket1/object1" },
    { "s3://user1:pwd1@s3/bucket1/object1", "s3://bucket1/object1" },
    // translations w/ additional '/' on object name
    { "s3n://s3n/bucket1/object1part1/object1part2", "s3n://bucket1/object1part1/object1part2" },
    { "s3://s3/bucket1/object1part1/object1part2", "s3://bucket1/object1part1/object1part2" },
    { "s3://user1:pwd1@s3/bucket1/object1part1/object1part2", "s3://bucket1/object1part1/object1part2" },
    // pass-through translations
    { "s3a://bucket1/object1", "s3a://bucket1/object1" },
    { "s3://bucket1/object1", "s3://bucket1/object1" },
    { "s3n://bucket1/object1", "s3n://bucket1/object1" },
    // other files/URIs, non S3, should be pass-through
    { "hdfs:///tmp/file01.txt", "hdfs:///tmp/file01.txt" },
    { "ftp:///tmp/file01.txt", "ftp:///tmp/file01.txt" },
    { "http://somehost.org/tests.html", "http://somehost.org/tests.html" },
    { "whatever:///tmp/file01.txt", "whatever:///tmp/file01.txt" },
    { "/tmp/file01.txt", "/tmp/file01.txt" },
    { "/tmp/Filew/2#&?=)(:~8MixedChars-Seemssendmail.cf;.txt", "/tmp/Filew/2#&?=)(:~8MixedChars-Seemssendmail.cf;.txt" }
  };

  @Mock
  AbstractMeta transMetaMock;

  @Before
  public void setup() {
    MockitoAnnotations.initMocks( this );
    when( transMetaMock.environmentSubstitute( anyString() ) ).thenAnswer( invocation -> invocation.getArgument( 0 ) );
  }

  @Test
  public void testIsS3URISchemeForS3() {
    assertTrue( FileUtil.isS3URIScheme( "s3" ) );
    assertTrue( FileUtil.isS3URIScheme( "s3n" ) );
    assertTrue( FileUtil.isS3URIScheme( "s3a" ) );
  }

  @Test
  public void testIsS3URISchemeForNotS3() {
    assertFalse( FileUtil.isS3URIScheme( "hdfs" ) );
    assertFalse( FileUtil.isS3URIScheme( "http" ) );
    assertFalse( FileUtil.isS3URIScheme( "file" ) );
    assertFalse( FileUtil.isS3URIScheme( "none" ) );
  }

  @Test
  public void testIsS3URIForS3() {
    assertTrue( FileUtil.isS3URI( URI.create( "s3a://b1/o1" ) ) );
    assertTrue( FileUtil.isS3URI( URI.create( "s3n://s3n/b1/o1" ) ) );
    assertTrue( FileUtil.isS3URI( URI.create( "s3n://b1/o1" ) ) );
    assertTrue( FileUtil.isS3URI( URI.create( "s3://b1/o1" ) ) );
    assertTrue( FileUtil.isS3URI( URI.create( "s3://s3/b1/o1" ) ) );
    assertTrue( FileUtil.isS3URI( URI.create( "s3://usr:pwd@s3/b1/o1" ) ) );
  }

  @Test
  public void testIsS3URIForNotS3() {
    assertFalse( FileUtil.isS3URI( URI.create( "file://file01.txt" ) ) );
    assertFalse( FileUtil.isS3URI( URI.create( "http://some.host.com/tests01.html" ) ) );
    assertFalse( FileUtil.isS3URI( URI.create( "hdfs://path/to/hdfs/file.01" ) ) );
    assertFalse( FileUtil.isS3URI( URI.create( "hdfs:/path/to/hdfs/file.02" ) ) );
    assertFalse( FileUtil.isS3URI( URI.create( "/tmp/file01.txt" ) ) );
    assertFalse( FileUtil.isS3URI( URI.create( "whenever://file02.txt" ) ) );
    assertFalse( FileUtil.isS3URI( null ) );
  }

  @Test
  public void testIsPvfsUriForPvfs() {
    assertTrue( FileUtil.isPvfsUri( URI.create( "pvfs://connection-name/path/to/file" ) ) );
    assertTrue( FileUtil.isPvfsUri( URI.create( "pvfs://my-connection/bucket/object" ) ) );
    assertTrue( FileUtil.isPvfsUri( URI.create( "pvfs://conn123/file.txt" ) ) );
  }

  @Test
  public void testIsPvfsUriForNotPvfs() {
    assertFalse( FileUtil.isPvfsUri( URI.create( "s3://bucket/object" ) ) );
    assertFalse( FileUtil.isPvfsUri( URI.create( "hdfs://path/to/file" ) ) );
    assertFalse( FileUtil.isPvfsUri( URI.create( "file://file01.txt" ) ) );
    assertFalse( FileUtil.isPvfsUri( URI.create( "http://some.host.com/tests01.html" ) ) );
    assertFalse( FileUtil.isPvfsUri( URI.create( "gs://bucket/object" ) ) );
    assertFalse( FileUtil.isPvfsUri( URI.create( "/tmp/file01.txt" ) ) );
    assertFalse( FileUtil.isPvfsUri( null ) );
  }

  @Test
  public void testIsHcUriForHc() {
    assertTrue( FileUtil.isHcUri( URI.create( "hc://connection-name/path/to/file" ) ) );
    assertTrue( FileUtil.isHcUri( URI.create( "hc://my-connection/bucket/object" ) ) );
    assertTrue( FileUtil.isHcUri( URI.create( "hc://conn123/file.txt" ) ) );
  }

  @Test
  public void testIsHcUriForNotHc() {
    assertFalse( FileUtil.isHcUri( URI.create( "s3://bucket/object" ) ) );
    assertFalse( FileUtil.isHcUri( URI.create( "hdfs://path/to/file" ) ) );
    assertFalse( FileUtil.isHcUri( URI.create( "file://file01.txt" ) ) );
    assertFalse( FileUtil.isHcUri( URI.create( "http://some.host.com/tests01.html" ) ) );
    assertFalse( FileUtil.isHcUri( URI.create( "pvfs://connection-name/path/to/file" ) ) );
    assertFalse( FileUtil.isHcUri( URI.create( "gs://bucket/object" ) ) );
    assertFalse( FileUtil.isHcUri( URI.create( "/tmp/file01.txt" ) ) );
    assertFalse( FileUtil.isHcUri( null ) );
  }


  @Test
  public void testTranslateInternalS3URIWithString() {
    // run tests for all translation strings above.
    Arrays.stream( s3UriTranslations ).forEach( t ->
      assertEquals( "Failed translating " + t[ 0 ] + " into " + t[ 1 ],
        FileUtil.translateInternalS3URI( t[ 0 ] ), t[ 1 ] ) );
  }

  @Test
  public void testTranslateInternalS3URIWithURI() {
    // run tests for all translation strings above.
    Arrays.stream( s3UriTranslations ).forEach( t ->
      assertEquals( "Failed translating " + t[ 0 ] + " into " + t[ 1 ],
        FileUtil.translateInternalS3URI( URI.create( t[ 0 ] ) ), URI.create( t[ 1 ] ) ) );
  }

  @Test
  public void testTranslateInternalS3URIWithArray() throws FileSystemException {
    String[] uris = Arrays.stream( s3UriTranslations ).map( t -> t[ 0 ] ).toArray( size -> new String[ size ] );
    String[] expectedUris = Arrays.stream( s3UriTranslations ).map( t -> t[ 1 ] ).toArray( size -> new String[ size ] );

    assertArrayEquals( FileUtil.translateUris( uris, transMetaMock ), expectedUris );
  }

  @Test
  public void testTranslateUrisWithMixedSchemes() throws Exception {
    // Define test URIs with various schemes
    String ftpUri = "ftp://server.example.com/data/file.txt";
    String pvfsUri = FileUtil.PVFS + "://my-connection/bucket/data.csv";
    String hcUri = FileUtil.HC + "://hadoop-cluster/warehouse/table";
    String fileUri = FileUtil.FILE + ":///local/path/to/file.txt";
    String localPath = "/some/path";

    // Define expected translations
    String ftpExpected = ftpUri; // ftp passes through unchanged
    String pvfsProviderUri = FileUtil.S3 + "://bucket/data.csv"; // pvfs resolves to s3
    String pvfsExpected = FileUtil.S3A + "://bucket/data.csv"; // s3 gets converted to s3a
    String hcOriginalUri = FileUtil.HDFS + "://namenode:8020/warehouse/table"; // hc resolves to hdfs
    String hcExpected = hcOriginalUri;
    String fileExpected = fileUri; // file passes through unchanged
    String localPathExpected = localPath; // local path passes through unchanged

    String[] uris = { ftpUri, pvfsUri, hcUri, fileUri, localPath };
    String[] expectedUris = { ftpExpected, pvfsExpected, hcExpected, fileExpected, localPathExpected };

    try ( MockedStatic<KettleVFS> kettleVFSMockedStatic = mockStatic( KettleVFS.class ) ) {
      // Mock KettleVFS instance
      KettleVFS kettleVFSInstance = mock( KettleVFS.class );
      kettleVFSMockedStatic.when( KettleVFS::getInstance ).thenReturn( kettleVFSInstance );

      // Create mocked ConnectionFileObject for pvfs URI
      ConnectionFileObject pvfsConnectionFileObject = createMockedConnectionFileObject( pvfsUri, pvfsProviderUri );
      when( kettleVFSInstance.getFileObject( pvfsUri ) ).thenReturn( pvfsConnectionFileObject );

      // Create mocked AliasedFileObject for hc URI
      FileObject hcAliasedFileObject = createMockedAliasedFileObject( hcUri, hcOriginalUri );
      when( kettleVFSInstance.getFileObject( hcUri ) ).thenReturn( hcAliasedFileObject );

      // Test the array translation
      String[] translatedUris = FileUtil.translateUris( uris, transMetaMock );
      assertArrayEquals( expectedUris, translatedUris );
    }
  }

  /**
   * Helper method to create a mocked ConnectionFileObject with all necessary method chains.
   *
   * @param pvfsUri     the URI string to return from getPublicURIString()
   * @param providerUri the URI string to create a real URI object from
   * @return mocked ConnectionFileObject with configured behavior
   */
  private ConnectionFileObject createMockedConnectionFileObject( String pvfsUri, String providerUri )
    throws Exception {
    ConnectionFileObject connectionFileObject = mock( ConnectionFileObject.class );
    FileObject resolvedFileObject = mock( FileObject.class );

    when( connectionFileObject.getResolvedFileObject() ).thenReturn( resolvedFileObject );
    when( connectionFileObject.getPublicURIString() ).thenReturn( pvfsUri );
    when( connectionFileObject.getURI() ).thenReturn( URI.create( pvfsUri ) );
    when( resolvedFileObject.getPublicURIString() ).thenReturn( providerUri );
    when( resolvedFileObject.getURI() ).thenReturn( URI.create( providerUri ) );

    return connectionFileObject;
  }

  /**
   * Helper method to create a mocked FileObject that implements AliasedFileObject interface.
   * This allows the mock to pass instanceof checks for AliasedFileObject while being a FileObject.
   *
   * @param hcUri       the URI string (not used directly, but kept for consistency with ConnectionFileObject approach)
   * @param originalUri the original URI string to return from getOriginalURIString()
   * @return mocked FileObject that also implements AliasedFileObject with configured behavior
   */
  private FileObject createMockedAliasedFileObject( String hcUri, String originalUri ) {
    FileObject aliasedFileObject = mock( FileObject.class, withSettings().extraInterfaces( AliasedFileObject.class ) );

    when( aliasedFileObject.getPublicURIString() ).thenReturn( hcUri );
    when( ((AliasedFileObject) aliasedFileObject).getOriginalURIString() ).thenReturn( originalUri );

    return aliasedFileObject;
  }

  @Test
  public void testTranslateUri_PVFS() throws Exception {
    String filePath1 = "/location/of/file";
    String filePath2 = "/another/location/of/file";
    String googleConnectionName = "google-connection-name";
    String s3ConnectionName = "s3-connection-name";
    String pvfsGoogleUri = FileUtil.PVFS + "://" + googleConnectionName + filePath1;
    String pvfsS3Uri = FileUtil.PVFS + "://" + s3ConnectionName + filePath2;
    String providerGoogleUri = FileUtil.GS + ":/" + filePath1;
    String providerS3Uri = FileUtil.S3 + ":/" + filePath2;
    String providerS3AUri = FileUtil.S3A + ":/" + filePath2;

    try ( MockedStatic<KettleVFS> kettleVFSMockedStatic = mockStatic( KettleVFS.class ) ) {
      // Create mocked ConnectionFileObjects using helper method
      ConnectionFileObject googleConnectionFileObject =
        createMockedConnectionFileObject( pvfsGoogleUri, providerGoogleUri );
      ConnectionFileObject s3ConnectionFileObject = createMockedConnectionFileObject( pvfsS3Uri, providerS3Uri );

      // Mock KettleVFS.getInstance() and its getFileObject calls
      KettleVFS kettleVFSInstance = mock( KettleVFS.class );
      kettleVFSMockedStatic.when( KettleVFS::getInstance ).thenReturn( kettleVFSInstance );
      when( kettleVFSInstance.getFileObject( pvfsGoogleUri ) ).thenReturn( googleConnectionFileObject );
      when( kettleVFSInstance.getFileObject( pvfsS3Uri ) ).thenReturn( s3ConnectionFileObject );

      // Test Google Cloud Storage translation
      String translatedGoogleUri = FileUtil.translateUri( pvfsGoogleUri, transMetaMock );
      assertEquals( providerGoogleUri, translatedGoogleUri );

      // Test S3 translation (should convert s3 to s3a)
      String translatedS3Uri = FileUtil.translateUri( pvfsS3Uri, transMetaMock );
      assertEquals( providerS3AUri, translatedS3Uri ); // NOTE: testing result s3 -> s3a
    }
  }


  @Test
  public void testAssertHadoopPathExists() throws IOException {
    assertThrows( FileNotFoundException.class, () ->
      FileUtil.assertHadoopPathExists( "/some/path/that/does/not/exist//123aaaAAA",
        new Configuration( true ) ) );
  }

  @Test
  public void testTranslatePvfsFileObjectWithRegularGsFileObject() throws Exception {
    String gsUri = FileUtil.GS + "://bucket/path/to/file";

    // Create a regular FileObject (not ConnectionFileObject) that represents a gs URI
    FileObject gsFileObject = mock( FileObject.class );
    URI gsUriObj = URI.create( gsUri );

    when( gsFileObject.getPublicURIString() ).thenReturn( gsUri );
    when( gsFileObject.getURI() ).thenReturn( gsUriObj );

    // Test that the gs URI is returned unchanged for non-ConnectionFileObject
    String translatedUri = FileUtil.translatePvfsFileObject( gsFileObject );
    assertEquals( gsUri, translatedUri );
  }

  @Test
  public void testTranslatePvfsFileObjectWithNullResolvedFileObject() {
    String pvfsUri = "pvfs://connection-name/path/to/file";

    // Create a mock ConnectionFileObject that returns null for getResolvedFileObject()
    ConnectionFileObject connectionFileObject = mock( ConnectionFileObject.class );
    when( connectionFileObject.getResolvedFileObject() ).thenReturn( null );
    when( connectionFileObject.getPublicURIString() ).thenReturn( pvfsUri );

    assertThrows( FileSystemException.class, () -> FileUtil.translatePvfsFileObject( connectionFileObject ) );
  }

  @Test
  public void testTranslateUriWithKettleException() throws Exception {
    String pvfsUri = "pvfs://connection-name/path/to/file";

    try ( MockedStatic<KettleVFS> kettleVFSMockedStatic = mockStatic( KettleVFS.class ) ) {
      KettleVFS kettleVFSInstance = mock( KettleVFS.class );
      kettleVFSMockedStatic.when( KettleVFS::getInstance ).thenReturn( kettleVFSInstance );
      when( kettleVFSInstance.getFileObject( pvfsUri ) ).thenThrow( new KettleFileException( "Test exception" ) );

      assertThrows( FileSystemException.class, () -> FileUtil.translateUri( pvfsUri, transMetaMock ) );
    }
  }

  @Test
  public void testTranslateUriWithNullUri() {
    assertThrows( IllegalArgumentException.class, () -> FileUtil.translateUri( null, transMetaMock ) );
  }

  @Test
  public void testTranslatePvfsFileObjectWithNullFileObject() {
    assertThrows( NullPointerException.class, () -> FileUtil.translatePvfsFileObject( null ) );
  }

  @Test
  public void testTranslateHcFileObjectWithAliasedFileObject() throws Exception {
    String hcUri = FileUtil.HC + "://connection-name/path/to/file";
    String originalHdfsUri = FileUtil.HDFS + "://namenode:8020/path/to/file";

    // Create a mocked FileObject that implements AliasedFileObject using helper method
    FileObject aliasedFileObject = createMockedAliasedFileObject( hcUri, originalHdfsUri );

    // Test that the original URI is returned for AliasedFileObject
    String translatedUri = FileUtil.translateHcFileObject( aliasedFileObject );
    assertEquals( originalHdfsUri, translatedUri );
  }

  @Test
  public void testTranslateHcFileObjectWithRegularHdfsFileObject() throws Exception {
    String hdfsUri = FileUtil.HDFS + "://namenode:8020/path/to/file";

    // Create a regular FileObject (not AliasedFileObject) that represents an hdfs URI
    FileObject hdfsFileObject = mock( FileObject.class );
    URI hdfsUriObj = URI.create( hdfsUri );

    when( hdfsFileObject.getPublicURIString() ).thenReturn( hdfsUri );
    when( hdfsFileObject.getURI() ).thenReturn( hdfsUriObj );

    // Test that the hdfs URI is returned unchanged for non-AliasedFileObject
    String translatedUri = FileUtil.translateHcFileObject( hdfsFileObject );
    assertEquals( hdfsUri, translatedUri );
  }

  @Test
  public void testTranslateHcFileObjectWithNullFileObject() {
    assertThrows( NullPointerException.class, () -> FileUtil.translateHcFileObject( null ) );
  }

  @Test
  public void testTranslateUri_HC() throws Exception {
    String filePath = "/warehouse/data/table";
    String hcConnectionName = "hadoop-cluster-connection";
    String hcUri = FileUtil.HC + "://" + hcConnectionName + filePath;
    String originalHdfsUri = FileUtil.HDFS + "://namenode:8020" + filePath;

    try ( MockedStatic<KettleVFS> kettleVFSMockedStatic = mockStatic( KettleVFS.class ) ) {
      // Create mocked FileObject that implements AliasedFileObject using helper method
      FileObject aliasedFileObject = createMockedAliasedFileObject( hcUri, originalHdfsUri );

      // Mock KettleVFS.getInstance() and its getFileObject call
      KettleVFS kettleVFSInstance = mock( KettleVFS.class );
      kettleVFSMockedStatic.when( KettleVFS::getInstance ).thenReturn( kettleVFSInstance );
      when( kettleVFSInstance.getFileObject( hcUri ) ).thenReturn( aliasedFileObject );

      // Test HC translation
      String translatedUri = FileUtil.translateUri( hcUri, transMetaMock );
      assertEquals( originalHdfsUri, translatedUri );
    }
  }

  @Test
  public void testTranslateHcUriWithKettleException() throws Exception {
    String hcUri = "hc://connection-name/path/to/file";

    try ( MockedStatic<KettleVFS> kettleVFSMockedStatic = mockStatic( KettleVFS.class ) ) {
      KettleVFS kettleVFSInstance = mock( KettleVFS.class );
      kettleVFSMockedStatic.when( KettleVFS::getInstance ).thenReturn( kettleVFSInstance );
      when( kettleVFSInstance.getFileObject( hcUri ) ).thenThrow( new KettleFileException( "Test exception" ) );

      assertThrows( FileSystemException.class, () -> FileUtil.translateUri( hcUri, transMetaMock ) );
    }
  }

  @Test
  public void testTranslateUriEnvironmentSubstitute() throws Exception {
    String path = "${AVRO_FILE_PATH}/data.avro";
    String expectedPath = "/home/user/data.avro";
    System.getProperties().setProperty( "AVRO_FILE_PATH", "/home/user" );
    when( transMetaMock.environmentSubstitute( path ) ).thenReturn( System.getProperty( "AVRO_FILE_PATH" ) + "/data.avro" );
    String outputUri = FileUtil.translateUri( path, transMetaMock );
    assertEquals( expectedPath, outputUri );
  }

  @Test
  public void testTranslateUriEnvironmentSubstitute_abstractMetaIsNull() throws Exception {
    String path = "${AVRO_FILE_PATH}/data.avro";
    System.getProperties().setProperty( "AVRO_FILE_PATH", "/home/user" );
    String outputUri = FileUtil.translateUri( path, null );
    // no substitution
    assertEquals( path, outputUri );
  }
}
