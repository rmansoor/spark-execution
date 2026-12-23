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

package com.pentaho.di.engine.spark;

import com.google.common.jimfs.Configuration;
import com.google.common.jimfs.Jimfs;
import com.pentaho.di.engine.spark.plugintype.SparkEnginePluginType;
import com.pentaho.di.engine.spark.util.Util;
import junit.framework.TestCase;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.pentaho.di.core.KettleClientEnvironment;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.compress.CompressionPluginType;
import org.pentaho.di.core.encryption.TwoWayPasswordEncoderPluginType;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.exception.KettleFileException;
import org.pentaho.di.core.extension.ExtensionPointPluginType;
import org.pentaho.di.core.plugins.DatabasePluginType;
import org.pentaho.di.core.plugins.EnginePluginType;
import org.pentaho.di.core.plugins.ImportRulePluginType;
import org.pentaho.di.core.plugins.KettleLifecyclePluginType;
import org.pentaho.di.core.plugins.LifecyclePluginType;
import org.pentaho.di.core.plugins.PluginTypeInterface;
import org.pentaho.di.core.plugins.StepPluginType;
import org.pentaho.di.core.row.value.ValueMetaPluginType;
import org.pentaho.di.core.service.ServiceProviderPluginType;

import java.io.IOException;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

public class SystemManagerTest extends TestCase {

  // System property key constants
  private static final String PROP_ARCHIVE_DIR_NAME_EXECUTOR = "archiveDirNameExecutor";
  private static final String PROP_ARCHIVE_DIR_NAME_METASTORE = "archiveDirNameMetastore";
  private static final String PROP_PENTAHO_USER_DIR = "pentaho.user.dir";
  private static final String PROP_DI_HOME = "DI_HOME";
  private static final String PROP_KETTLE_PLUGIN_BASE_FOLDERS = "KETTLE_PLUGIN_BASE_FOLDERS";
  private static final String PROP_PENTAHO_METASTORE_FOLDER = "PENTAHO_METASTORE_FOLDER";
  private static final String PROP_KETTLE_SHARED_OBJECTS = "KETTLE_SHARED_OBJECTS";
  private static final String PROP_CLIENT_ID = "clientId";

  // Plugin name constants for Util.overridePlugin()
  private static final String HADOOP_FILE_INPUT_PLUGIN = "HadoopFileInputPlugin";
  private static final String TEXT_FILE_INPUT_PLUGIN = "TextFileInput";
  private static final String HADOOP_FILE_OUTPUT_PLUGIN = "HadoopFileOutputPlugin";
  private static final String TEXT_FILE_OUTPUT_PLUGIN = "TextFileOutput";

  private FileSystem fileSystem;
  private Path testDirectory;

  @Before
  public void setUp() throws IOException {
    // Create in-memory file system using Jimfs
    fileSystem = Jimfs.newFileSystem( Configuration.unix() );
    testDirectory = fileSystem.getPath( "/test" );
    Files.createDirectory( testDirectory );

    // Clear any system properties that might affect tests
    System.clearProperty( PROP_ARCHIVE_DIR_NAME_EXECUTOR );
    System.clearProperty( PROP_ARCHIVE_DIR_NAME_METASTORE );
    System.clearProperty( PROP_PENTAHO_USER_DIR );
    System.clearProperty( PROP_DI_HOME );
    System.clearProperty( PROP_KETTLE_PLUGIN_BASE_FOLDERS );
    System.clearProperty( PROP_PENTAHO_METASTORE_FOLDER );
    System.clearProperty( PROP_KETTLE_SHARED_OBJECTS );
    System.clearProperty( PROP_CLIENT_ID );
  }

  @After
  public void tearDown() throws IOException {
    if ( fileSystem != null ) {
      fileSystem.close();
    }
    // Clear system properties after test
    System.clearProperty( PROP_ARCHIVE_DIR_NAME_EXECUTOR );
    System.clearProperty( PROP_ARCHIVE_DIR_NAME_METASTORE );
    System.clearProperty( PROP_PENTAHO_USER_DIR );
    System.clearProperty( PROP_DI_HOME );
    System.clearProperty( PROP_KETTLE_PLUGIN_BASE_FOLDERS );
    System.clearProperty( PROP_PENTAHO_METASTORE_FOLDER );
    System.clearProperty( PROP_KETTLE_SHARED_OBJECTS );
    System.clearProperty( PROP_CLIENT_ID );
  }

  /**
   * Helper method to verify that KettleClientEnvironment.init was called with the expected plugin types.
   * Captures the list argument and verifies it contains the exact plugin type instances in order.
   */
  private void verifyKettleClientEnvironmentInit( MockedStatic<KettleClientEnvironment> mockedClientEnv,
                                                  PluginTypeInterface... expectedPluginTypes ) {
    ArgumentCaptor<List<PluginTypeInterface>> listCaptor = ArgumentCaptor.forClass( List.class );
    mockedClientEnv.verify( () -> KettleClientEnvironment.init( listCaptor.capture() ), times( 1 ) );

    List<PluginTypeInterface> capturedList = listCaptor.getValue();
    assertEquals( "KettleClientEnvironment.init list size mismatch",
      expectedPluginTypes.length, capturedList.size() );

    for ( int i = 0; i < expectedPluginTypes.length; i++ ) {
      assertEquals( "KettleClientEnvironment.init list element " + i + " mismatch",
        expectedPluginTypes[ i ], capturedList.get( i ) );
    }
  }

  /**
   * Helper method to verify that KettleEnvironment.init was called with the expected plugin types and false flag.
   * Captures the list argument and verifies it contains the exact plugin type instances in order.
   */
  private void verifyKettleEnvironmentInit( MockedStatic<KettleEnvironment> mockedKettleEnv,
                                            PluginTypeInterface... expectedPluginTypes ) {
    ArgumentCaptor<List<PluginTypeInterface>> listCaptor = ArgumentCaptor.forClass( List.class );
    ArgumentCaptor<Boolean> boolCaptor = ArgumentCaptor.forClass( Boolean.class );

    mockedKettleEnv.verify( () -> KettleEnvironment.init( listCaptor.capture(), boolCaptor.capture() ), times( 1 ) );

    List<PluginTypeInterface> capturedList = listCaptor.getValue();
    assertEquals( "KettleEnvironment.init list size mismatch",
      expectedPluginTypes.length, capturedList.size() );

    for ( int i = 0; i < expectedPluginTypes.length; i++ ) {
      assertEquals( "KettleEnvironment.init list element " + i + " mismatch",
        expectedPluginTypes[ i ], capturedList.get( i ) );
    }

    assertEquals( "KettleEnvironment.init second parameter should be false",
      Boolean.FALSE, boolCaptor.getValue() );
  }

  @Test
  public void testGetOperationFactoryPluginRegistry() throws Exception {

    SystemManager systemManager = spy( new SystemManager() );

    assertNotNull( systemManager.getOperationFactoryPluginRegistry() );
    verify( systemManager, atLeastOnce() ).initializeOnce();
  }

  // ==================== Tests for setExecutorAssembly ====================

  @Test
  public void testSetExecutorAssembly_NoSystemProperty() throws Exception {
    // When archiveDirNameExecutor system property is not set, no action should be taken
    SystemManager.setExecutorAssembly( testDirectory );

    // Verify that system properties are not set
    assertNull( System.getProperty( PROP_PENTAHO_USER_DIR ) );
    assertNull( System.getProperty( PROP_DI_HOME ) );
    assertNull( System.getProperty( PROP_KETTLE_PLUGIN_BASE_FOLDERS ) );
  }

  @Test
  public void testSetExecutorAssembly_WithValidArchive() throws Exception {
    // Setup: Create the expected directory structure
    String archiveName = "executor-archive";
    System.setProperty( PROP_ARCHIVE_DIR_NAME_EXECUTOR, archiveName );

    Path archivePath = testDirectory.resolve( archiveName );
    Path dataIntegrationPath = archivePath.resolve( "data-integration" );
    Path dataIntegrationPluginsPath = dataIntegrationPath.resolve( "plugins" );
    Files.createDirectories( dataIntegrationPluginsPath );

    // Execute
    SystemManager.setExecutorAssembly( testDirectory );

    // Verify system properties are set correctly
    assertEquals( dataIntegrationPath.toAbsolutePath().toString(),
      System.getProperty( PROP_DI_HOME ) );
    assertEquals( dataIntegrationPluginsPath.toAbsolutePath().toString(),
      System.getProperty( PROP_KETTLE_PLUGIN_BASE_FOLDERS ) );
  }

  @Test
  public void testSetExecutorAssembly_ArchiveNotFound() {
    // Setup: Set system property but don't create the archive
    String archiveName = "nonexistent-archive";
    System.setProperty( PROP_ARCHIVE_DIR_NAME_EXECUTOR, archiveName );

    // Execute & Verify: Should throw KettleFileException
    KettleFileException exception = assertThrows( KettleFileException.class,
      () -> SystemManager.setExecutorAssembly( testDirectory ) );

    assertTrue( exception.getMessage().contains( "File does not exist" ) );
  }

  @Test
  public void testSetExecutorAssembly_DataIntegrationFolderMissing() throws Exception {
    // Setup: Create archive but not the data-integration folder
    String archiveName = "executor-archive";
    System.setProperty( PROP_ARCHIVE_DIR_NAME_EXECUTOR, archiveName );

    Path archivePath = testDirectory.resolve( archiveName );
    Files.createDirectory( archivePath );
    // Note: NOT creating data-integration folder

    // Execute & Verify: Should throw KettleFileException
    KettleFileException exception = assertThrows( KettleFileException.class,
      () -> SystemManager.setExecutorAssembly( testDirectory ) );

    assertTrue( exception.getMessage().contains( "File does not exist" ) );
    assertTrue( exception.getMessage().contains( "data-integration" ) );
  }

  @Test
  public void testSetExecutorAssembly_PluginsFolderMissing() throws Exception {
    // Setup: Create archive and data-integration but not the plugins folder
    String archiveName = "executor-archive";
    System.setProperty( PROP_ARCHIVE_DIR_NAME_EXECUTOR, archiveName );

    Path archivePath = testDirectory.resolve( archiveName );
    Path dataIntegrationPath = archivePath.resolve( "data-integration" );
    Files.createDirectories( archivePath );
    Files.createDirectory( dataIntegrationPath );
    // Note: NOT creating plugins folder

    // Execute & Verify: Should throw KettleFileException
    KettleFileException exception = assertThrows( KettleFileException.class,
      () -> SystemManager.setExecutorAssembly( testDirectory ) );

    assertTrue( exception.getMessage().contains( "File does not exist" ) );
    assertTrue( exception.getMessage().contains( "plugins" ) );
  }

  // ==================== Tests for setMetastoreArchive ====================

  @Test
  public void testSetMetastoreArchive_NoSystemProperty() throws Exception {
    // When archiveDirNameMetastore system property is not set, no action should be taken
    SystemManager.setMetastoreArchive( testDirectory );

    // Verify that system property is not set
    assertNull( System.getProperty( PROP_PENTAHO_METASTORE_FOLDER ) );
    assertNull( System.getProperty( PROP_KETTLE_SHARED_OBJECTS ) );
  }

  @Test
  public void testSetMetastoreArchive_WithValidArchiveAndSharedXML() throws Exception {
    // Setup: Create the expected directory structure
    String archiveName = "metastore-archive";
    System.setProperty( PROP_ARCHIVE_DIR_NAME_METASTORE, archiveName );

    Path archivePath = testDirectory.resolve( archiveName );
    Path pentahoMetastorePath = archivePath.resolve( ".pentaho" );
    Files.createDirectories( pentahoMetastorePath );

    // Create shared.xml archive structure
    Path kettleFolder = archivePath.resolve( ".kettle" );
    Files.createDirectories( kettleFolder );
    Path sharedObjectsFile = archivePath.resolve( ".kettle/shared.xml" );
    Files.createFile( sharedObjectsFile );

    // Execute
    SystemManager.setMetastoreArchive( testDirectory );

    // Verify system property is set correctly
    assertEquals( pentahoMetastorePath.toAbsolutePath().toString(),
      System.getProperty( PROP_PENTAHO_METASTORE_FOLDER ) );
    assertEquals( sharedObjectsFile.toAbsolutePath().toString(),
      System.getProperty( PROP_KETTLE_SHARED_OBJECTS ) );

  }

  @Test
  public void testSetMetastoreArchive_WithValidArchiveWithoutSharedXML() throws Exception {
    // Setup: Create the expected directory structure
    String archiveName = "metastore-archive";
    System.setProperty( PROP_ARCHIVE_DIR_NAME_METASTORE, archiveName );

    Path archivePath = testDirectory.resolve( archiveName );
    Path pentahoMetastorePath = archivePath.resolve( ".pentaho" );
    Files.createDirectories( pentahoMetastorePath );

    // Execute
    SystemManager.setMetastoreArchive( testDirectory );

    // Verify system property is set correctly
    assertEquals( pentahoMetastorePath.toAbsolutePath().toString(),
      System.getProperty( PROP_PENTAHO_METASTORE_FOLDER ) );
    assertNull( System.getProperty( PROP_KETTLE_SHARED_OBJECTS ) );

  }

  @Test
  public void testSetMetastoreArchive_ArchiveNotFound() {
    // Setup: Set system property but don't create the archive
    String archiveName = "nonexistent-metastore";
    System.setProperty( PROP_ARCHIVE_DIR_NAME_METASTORE, archiveName );

    // Execute & Verify: Should throw KettleFileException
    KettleFileException exception = assertThrows( KettleFileException.class,
      () -> SystemManager.setMetastoreArchive( testDirectory ) );

    assertTrue( exception.getMessage().contains( "File does not exist" ) );
  }

  @Test
  public void testSetMetastoreArchive_PentahoFolderMissing() throws Exception {
    // Setup: Create archive but not the .pentaho folder
    String archiveName = "metastore-archive";
    System.setProperty( PROP_ARCHIVE_DIR_NAME_METASTORE, archiveName );

    Path archivePath = testDirectory.resolve( archiveName );
    Files.createDirectory( archivePath );
    // Note: NOT creating .pentaho folder

    // Execute & Verify: Should throw KettleFileException
    KettleFileException exception = assertThrows( KettleFileException.class,
      () -> SystemManager.setMetastoreArchive( testDirectory ) );

    assertTrue( exception.getMessage().contains( "File does not exist" ) );
    assertTrue( exception.getMessage().contains( ".pentaho" ) );
  }

  // ==================== Tests for initKettleEnvironment(Path) ====================

  @Test
  public void testInitKettleEnvironment_AsExecutor() throws Exception {
    // Setup
    System.setProperty( PROP_CLIENT_ID, "spark-executor" );

    // Create mock instances for plugin types
    ValueMetaPluginType mockValueMetaPluginType = org.mockito.Mockito.mock( ValueMetaPluginType.class );
    DatabasePluginType mockDatabasePluginType = org.mockito.Mockito.mock( DatabasePluginType.class );
    ExtensionPointPluginType mockExtensionPointPluginType = org.mockito.Mockito.mock( ExtensionPointPluginType.class );
    TwoWayPasswordEncoderPluginType mockTwoWayPasswordEncoderPluginType =
      org.mockito.Mockito.mock( TwoWayPasswordEncoderPluginType.class );
    ServiceProviderPluginType mockServiceProviderPluginType =
      org.mockito.Mockito.mock( ServiceProviderPluginType.class );

    StepPluginType mockStepPluginType = org.mockito.Mockito.mock( StepPluginType.class );
    EnginePluginType mockEnginePluginType = org.mockito.Mockito.mock( EnginePluginType.class );
    SparkEnginePluginType mockSparkEnginePluginType = org.mockito.Mockito.mock( SparkEnginePluginType.class );
    LifecyclePluginType mockLifecyclePluginType = org.mockito.Mockito.mock( LifecyclePluginType.class );
    KettleLifecyclePluginType mockKettleLifecyclePluginType =
      org.mockito.Mockito.mock( KettleLifecyclePluginType.class );
    ImportRulePluginType mockImportRulePluginType = org.mockito.Mockito.mock( ImportRulePluginType.class );
    CompressionPluginType mockCompressionPluginType = org.mockito.Mockito.mock( CompressionPluginType.class );

    try ( MockedStatic<KettleClientEnvironment> mockedClientEnv = mockStatic( KettleClientEnvironment.class );
          MockedStatic<KettleEnvironment> mockedKettleEnv = mockStatic( KettleEnvironment.class );
          MockedStatic<Util> mockedUtil = mockStatic( Util.class );
          MockedStatic<ValueMetaPluginType> mockedValueMeta = mockStatic( ValueMetaPluginType.class );
          MockedStatic<DatabasePluginType> mockedDatabase = mockStatic( DatabasePluginType.class );
          MockedStatic<ExtensionPointPluginType> mockedExtensionPoint = mockStatic( ExtensionPointPluginType.class );
          MockedStatic<TwoWayPasswordEncoderPluginType> mockedPasswordEncoder = mockStatic(
            TwoWayPasswordEncoderPluginType.class );
          MockedStatic<ServiceProviderPluginType> mockedServiceProvider = mockStatic( ServiceProviderPluginType.class );
          MockedStatic<StepPluginType> mockedStep = mockStatic( StepPluginType.class );
          MockedStatic<EnginePluginType> mockedEngine = mockStatic( EnginePluginType.class );
          MockedStatic<SparkEnginePluginType> mockedSparkEngine = mockStatic( SparkEnginePluginType.class );
          MockedStatic<LifecyclePluginType> mockedLifecycle = mockStatic( LifecyclePluginType.class );
          MockedStatic<KettleLifecyclePluginType> mockedKettleLifecycle = mockStatic( KettleLifecyclePluginType.class );
          MockedStatic<ImportRulePluginType> mockedImportRule = mockStatic( ImportRulePluginType.class );
          MockedStatic<CompressionPluginType> mockedCompression = mockStatic( CompressionPluginType.class ) ) {

      KettleClientEnvironment mockClientInstance = org.mockito.Mockito.mock( KettleClientEnvironment.class );
      mockedClientEnv.when( KettleClientEnvironment::getInstance ).thenReturn( mockClientInstance );

      // Mock all getInstance() calls to return our mock instances
      mockedValueMeta.when( ValueMetaPluginType::getInstance ).thenReturn( mockValueMetaPluginType );
      mockedDatabase.when( DatabasePluginType::getInstance ).thenReturn( mockDatabasePluginType );
      mockedExtensionPoint.when( ExtensionPointPluginType::getInstance ).thenReturn( mockExtensionPointPluginType );
      mockedPasswordEncoder.when( TwoWayPasswordEncoderPluginType::getInstance )
        .thenReturn( mockTwoWayPasswordEncoderPluginType );
      mockedServiceProvider.when( ServiceProviderPluginType::getInstance ).thenReturn( mockServiceProviderPluginType );

      mockedStep.when( StepPluginType::getInstance ).thenReturn( mockStepPluginType );
      mockedEngine.when( EnginePluginType::getInstance ).thenReturn( mockEnginePluginType );
      mockedSparkEngine.when( SparkEnginePluginType::getInstance ).thenReturn( mockSparkEnginePluginType );
      mockedLifecycle.when( LifecyclePluginType::getInstance ).thenReturn( mockLifecyclePluginType );
      mockedKettleLifecycle.when( KettleLifecyclePluginType::getInstance ).thenReturn( mockKettleLifecyclePluginType );
      mockedImportRule.when( ImportRulePluginType::getInstance ).thenReturn( mockImportRulePluginType );
      mockedCompression.when( CompressionPluginType::getInstance ).thenReturn( mockCompressionPluginType );

      // Execute - call protected static method directly
      SystemManager.initKettleEnvironment( testDirectory );

      // Verify KettleClientEnvironment calls
      verify( mockClientInstance, times( 1 ) )
        .setClient( KettleClientEnvironment.ClientType.OTHER );
      verify( mockClientInstance, times( 1 ) )
        .setClientID( "spark-executor" );

      // Verify KettleClientEnvironment.init was called with correct plugin types in correct order
      verifyKettleClientEnvironmentInit( mockedClientEnv,
        mockValueMetaPluginType,
        mockDatabasePluginType,
        mockExtensionPointPluginType,
        mockTwoWayPasswordEncoderPluginType,
        mockServiceProviderPluginType );

      // Verify KettleEnvironment.init was called with correct plugin types in correct order
      verifyKettleEnvironmentInit( mockedKettleEnv,
        mockStepPluginType,
        mockEnginePluginType,
        mockSparkEnginePluginType,
        mockLifecyclePluginType,
        mockKettleLifecyclePluginType,
        mockImportRulePluginType,
        mockCompressionPluginType );

      // Verify Util.overridePlugin was called for both plugin overrides
      mockedUtil.verify( () -> Util.overridePlugin( HADOOP_FILE_INPUT_PLUGIN, TEXT_FILE_INPUT_PLUGIN ), times( 1 ) );
      mockedUtil.verify( () -> Util.overridePlugin( HADOOP_FILE_OUTPUT_PLUGIN, TEXT_FILE_OUTPUT_PLUGIN ), times( 1 ) );
    }
  }

  @Test
  public void testInitKettleEnvironment_AsDriver() throws Exception {
    // Setup - not setting isExecutor or setting it to false
    System.setProperty( PROP_CLIENT_ID, "spark-driver" );

    // Create mock instances for plugin types
    ValueMetaPluginType mockValueMetaPluginType = org.mockito.Mockito.mock( ValueMetaPluginType.class );
    DatabasePluginType mockDatabasePluginType = org.mockito.Mockito.mock( DatabasePluginType.class );
    ExtensionPointPluginType mockExtensionPointPluginType = org.mockito.Mockito.mock( ExtensionPointPluginType.class );
    TwoWayPasswordEncoderPluginType mockTwoWayPasswordEncoderPluginType =
      org.mockito.Mockito.mock( TwoWayPasswordEncoderPluginType.class );
    ServiceProviderPluginType mockServiceProviderPluginType =
      org.mockito.Mockito.mock( ServiceProviderPluginType.class );

    StepPluginType mockStepPluginType = org.mockito.Mockito.mock( StepPluginType.class );
    EnginePluginType mockEnginePluginType = org.mockito.Mockito.mock( EnginePluginType.class );
    SparkEnginePluginType mockSparkEnginePluginType = org.mockito.Mockito.mock( SparkEnginePluginType.class );
    LifecyclePluginType mockLifecyclePluginType = org.mockito.Mockito.mock( LifecyclePluginType.class );
    KettleLifecyclePluginType mockKettleLifecyclePluginType =
      org.mockito.Mockito.mock( KettleLifecyclePluginType.class );
    ImportRulePluginType mockImportRulePluginType = org.mockito.Mockito.mock( ImportRulePluginType.class );
    CompressionPluginType mockCompressionPluginType = org.mockito.Mockito.mock( CompressionPluginType.class );

    try ( MockedStatic<KettleClientEnvironment> mockedClientEnv = mockStatic( KettleClientEnvironment.class );
          MockedStatic<KettleEnvironment> mockedKettleEnv = mockStatic( KettleEnvironment.class );
          MockedStatic<Util> mockedUtil = mockStatic( Util.class );
          MockedStatic<ValueMetaPluginType> mockedValueMeta = mockStatic( ValueMetaPluginType.class );
          MockedStatic<DatabasePluginType> mockedDatabase = mockStatic( DatabasePluginType.class );
          MockedStatic<ExtensionPointPluginType> mockedExtensionPoint = mockStatic( ExtensionPointPluginType.class );
          MockedStatic<TwoWayPasswordEncoderPluginType> mockedPasswordEncoder = mockStatic(
            TwoWayPasswordEncoderPluginType.class );
          MockedStatic<ServiceProviderPluginType> mockedServiceProvider = mockStatic( ServiceProviderPluginType.class );
          MockedStatic<StepPluginType> mockedStep = mockStatic( StepPluginType.class );
          MockedStatic<EnginePluginType> mockedEngine = mockStatic( EnginePluginType.class );
          MockedStatic<SparkEnginePluginType> mockedSparkEngine = mockStatic( SparkEnginePluginType.class );
          MockedStatic<LifecyclePluginType> mockedLifecycle = mockStatic( LifecyclePluginType.class );
          MockedStatic<KettleLifecyclePluginType> mockedKettleLifecycle = mockStatic( KettleLifecyclePluginType.class );
          MockedStatic<ImportRulePluginType> mockedImportRule = mockStatic( ImportRulePluginType.class );
          MockedStatic<CompressionPluginType> mockedCompression = mockStatic( CompressionPluginType.class ) ) {

      KettleClientEnvironment mockClientInstance = org.mockito.Mockito.mock( KettleClientEnvironment.class );
      mockedClientEnv.when( KettleClientEnvironment::getInstance ).thenReturn( mockClientInstance );

      // Mock all getInstance() calls to return our mock instances
      mockedValueMeta.when( ValueMetaPluginType::getInstance ).thenReturn( mockValueMetaPluginType );
      mockedDatabase.when( DatabasePluginType::getInstance ).thenReturn( mockDatabasePluginType );
      mockedExtensionPoint.when( ExtensionPointPluginType::getInstance ).thenReturn( mockExtensionPointPluginType );
      mockedPasswordEncoder.when( TwoWayPasswordEncoderPluginType::getInstance )
        .thenReturn( mockTwoWayPasswordEncoderPluginType );
      mockedServiceProvider.when( ServiceProviderPluginType::getInstance ).thenReturn( mockServiceProviderPluginType );

      mockedStep.when( StepPluginType::getInstance ).thenReturn( mockStepPluginType );
      mockedEngine.when( EnginePluginType::getInstance ).thenReturn( mockEnginePluginType );
      mockedSparkEngine.when( SparkEnginePluginType::getInstance ).thenReturn( mockSparkEnginePluginType );
      mockedLifecycle.when( LifecyclePluginType::getInstance ).thenReturn( mockLifecyclePluginType );
      mockedKettleLifecycle.when( KettleLifecyclePluginType::getInstance ).thenReturn( mockKettleLifecyclePluginType );
      mockedImportRule.when( ImportRulePluginType::getInstance ).thenReturn( mockImportRulePluginType );
      mockedCompression.when( CompressionPluginType::getInstance ).thenReturn( mockCompressionPluginType );

      // Execute - call protected static method directly
      SystemManager.initKettleEnvironment( testDirectory );

      // Verify KettleClientEnvironment calls
      verify( mockClientInstance, times( 1 ) )
        .setClient( KettleClientEnvironment.ClientType.OTHER );
      verify( mockClientInstance, times( 1 ) )
        .setClientID( "spark-driver" );

      // Verify KettleClientEnvironment.init was called with correct plugin types in correct order
      verifyKettleClientEnvironmentInit( mockedClientEnv,
        mockValueMetaPluginType,
        mockDatabasePluginType,
        mockExtensionPointPluginType,
        mockTwoWayPasswordEncoderPluginType,
        mockServiceProviderPluginType );

      // Verify KettleEnvironment.init was called with correct plugin types in correct order
      verifyKettleEnvironmentInit( mockedKettleEnv,
        mockStepPluginType,
        mockEnginePluginType,
        mockSparkEnginePluginType,
        mockLifecyclePluginType,
        mockKettleLifecyclePluginType,
        mockImportRulePluginType,
        mockCompressionPluginType );

      // Verify Util.overridePlugin was called for both plugin overrides
      mockedUtil.verify( () -> Util.overridePlugin( HADOOP_FILE_INPUT_PLUGIN, TEXT_FILE_INPUT_PLUGIN ), times( 1 ) );
      mockedUtil.verify( () -> Util.overridePlugin( HADOOP_FILE_OUTPUT_PLUGIN, TEXT_FILE_OUTPUT_PLUGIN ), times( 1 ) );
    }
  }

  @Test
  public void testInitKettleEnvironment_WithArchives() throws Exception {
    // Setup: Create both executor and metastore archives
    String executorArchiveName = "executor-archive";
    String metastoreArchiveName = "metastore-archive";
    System.setProperty( PROP_ARCHIVE_DIR_NAME_EXECUTOR, executorArchiveName );
    System.setProperty( PROP_ARCHIVE_DIR_NAME_METASTORE, metastoreArchiveName );

    // Create executor archive structure
    Path executorArchive = testDirectory.resolve( executorArchiveName );
    Path dataIntegration = executorArchive.resolve( "data-integration" );
    Path dataIntegrationPlugins = dataIntegration.resolve( "plugins" );
    Files.createDirectories( dataIntegrationPlugins );

    // Create metastore archive structure
    Path metastoreArchive = testDirectory.resolve( metastoreArchiveName );
    Path pentahoMetastore = metastoreArchive.resolve( ".pentaho" );
    Files.createDirectories( pentahoMetastore );

    // Create shared.xml archive structure
    Path kettleFolder = metastoreArchive.resolve( ".kettle" );
    Files.createDirectories( kettleFolder );
    Path sharedObjectsFile = metastoreArchive.resolve( ".kettle/shared.xml" );
    Files.createFile( sharedObjectsFile );
    

    // Create mock instances for plugin types
    ValueMetaPluginType mockValueMetaPluginType = org.mockito.Mockito.mock( ValueMetaPluginType.class );
    DatabasePluginType mockDatabasePluginType = org.mockito.Mockito.mock( DatabasePluginType.class );
    ExtensionPointPluginType mockExtensionPointPluginType = org.mockito.Mockito.mock( ExtensionPointPluginType.class );
    TwoWayPasswordEncoderPluginType mockTwoWayPasswordEncoderPluginType =
      org.mockito.Mockito.mock( TwoWayPasswordEncoderPluginType.class );
    ServiceProviderPluginType mockServiceProviderPluginType =
      org.mockito.Mockito.mock( ServiceProviderPluginType.class );

    StepPluginType mockStepPluginType = org.mockito.Mockito.mock( StepPluginType.class );
    EnginePluginType mockEnginePluginType = org.mockito.Mockito.mock( EnginePluginType.class );
    SparkEnginePluginType mockSparkEnginePluginType = org.mockito.Mockito.mock( SparkEnginePluginType.class );
    LifecyclePluginType mockLifecyclePluginType = org.mockito.Mockito.mock( LifecyclePluginType.class );
    KettleLifecyclePluginType mockKettleLifecyclePluginType =
      org.mockito.Mockito.mock( KettleLifecyclePluginType.class );
    ImportRulePluginType mockImportRulePluginType = org.mockito.Mockito.mock( ImportRulePluginType.class );
    CompressionPluginType mockCompressionPluginType = org.mockito.Mockito.mock( CompressionPluginType.class );

    try ( MockedStatic<KettleClientEnvironment> mockedClientEnv = mockStatic( KettleClientEnvironment.class );
          MockedStatic<KettleEnvironment> mockedKettleEnv = mockStatic( KettleEnvironment.class );
          MockedStatic<Util> mockedUtil = mockStatic( Util.class );
          MockedStatic<ValueMetaPluginType> mockedValueMeta = mockStatic( ValueMetaPluginType.class );
          MockedStatic<DatabasePluginType> mockedDatabase = mockStatic( DatabasePluginType.class );
          MockedStatic<ExtensionPointPluginType> mockedExtensionPoint = mockStatic( ExtensionPointPluginType.class );
          MockedStatic<TwoWayPasswordEncoderPluginType> mockedPasswordEncoder = mockStatic(
            TwoWayPasswordEncoderPluginType.class );
          MockedStatic<ServiceProviderPluginType> mockedServiceProvider = mockStatic( ServiceProviderPluginType.class );
          MockedStatic<StepPluginType> mockedStep = mockStatic( StepPluginType.class );
          MockedStatic<EnginePluginType> mockedEngine = mockStatic( EnginePluginType.class );
          MockedStatic<SparkEnginePluginType> mockedSparkEngine = mockStatic( SparkEnginePluginType.class );
          MockedStatic<LifecyclePluginType> mockedLifecycle = mockStatic( LifecyclePluginType.class );
          MockedStatic<KettleLifecyclePluginType> mockedKettleLifecycle = mockStatic( KettleLifecyclePluginType.class );
          MockedStatic<ImportRulePluginType> mockedImportRule = mockStatic( ImportRulePluginType.class );
          MockedStatic<CompressionPluginType> mockedCompression = mockStatic( CompressionPluginType.class ) ) {

      KettleClientEnvironment mockClientInstance = org.mockito.Mockito.mock( KettleClientEnvironment.class );
      mockedClientEnv.when( KettleClientEnvironment::getInstance ).thenReturn( mockClientInstance );

      // Mock all getInstance() calls to return our mock instances
      mockedValueMeta.when( ValueMetaPluginType::getInstance ).thenReturn( mockValueMetaPluginType );
      mockedDatabase.when( DatabasePluginType::getInstance ).thenReturn( mockDatabasePluginType );
      mockedExtensionPoint.when( ExtensionPointPluginType::getInstance ).thenReturn( mockExtensionPointPluginType );
      mockedPasswordEncoder.when( TwoWayPasswordEncoderPluginType::getInstance )
        .thenReturn( mockTwoWayPasswordEncoderPluginType );
      mockedServiceProvider.when( ServiceProviderPluginType::getInstance ).thenReturn( mockServiceProviderPluginType );

      mockedStep.when( StepPluginType::getInstance ).thenReturn( mockStepPluginType );
      mockedEngine.when( EnginePluginType::getInstance ).thenReturn( mockEnginePluginType );
      mockedSparkEngine.when( SparkEnginePluginType::getInstance ).thenReturn( mockSparkEnginePluginType );
      mockedLifecycle.when( LifecyclePluginType::getInstance ).thenReturn( mockLifecyclePluginType );
      mockedKettleLifecycle.when( KettleLifecyclePluginType::getInstance ).thenReturn( mockKettleLifecyclePluginType );
      mockedImportRule.when( ImportRulePluginType::getInstance ).thenReturn( mockImportRulePluginType );
      mockedCompression.when( CompressionPluginType::getInstance ).thenReturn( mockCompressionPluginType );

      // Execute - call protected static method directly
      SystemManager.initKettleEnvironment( testDirectory );

      // Verify system properties are set
      assertEquals( dataIntegration.toAbsolutePath().toString(),
        System.getProperty( PROP_DI_HOME ) );
      assertEquals( pentahoMetastore.toAbsolutePath().toString(),
        System.getProperty( PROP_PENTAHO_METASTORE_FOLDER ) );
      assertEquals( sharedObjectsFile.toAbsolutePath().toString(),
        System.getProperty( PROP_KETTLE_SHARED_OBJECTS ) );

      // Verify KettleClientEnvironment.init was called with correct plugin types in correct order
      verifyKettleClientEnvironmentInit( mockedClientEnv,
        mockValueMetaPluginType,
        mockDatabasePluginType,
        mockExtensionPointPluginType,
        mockTwoWayPasswordEncoderPluginType,
        mockServiceProviderPluginType );

      // Verify KettleEnvironment.init was called with correct plugin types in correct order
      verifyKettleEnvironmentInit( mockedKettleEnv,
        mockStepPluginType,
        mockEnginePluginType,
        mockSparkEnginePluginType,
        mockLifecyclePluginType,
        mockKettleLifecyclePluginType,
        mockImportRulePluginType,
        mockCompressionPluginType );

      // Verify Util.overridePlugin was called for both plugin overrides
      mockedUtil.verify( () -> Util.overridePlugin( HADOOP_FILE_INPUT_PLUGIN, TEXT_FILE_INPUT_PLUGIN ), times( 1 ) );
      mockedUtil.verify( () -> Util.overridePlugin( HADOOP_FILE_OUTPUT_PLUGIN, TEXT_FILE_OUTPUT_PLUGIN ), times( 1 ) );
    }
  }

  @Test
  public void testInitKettleEnvironment_ThrowsExceptionWhenArchiveMissing() throws Exception {
    // Setup: Set system property for executor but don't create the archive
    System.setProperty( PROP_ARCHIVE_DIR_NAME_EXECUTOR, "missing-archive" );

    try ( MockedStatic<KettleClientEnvironment> mockedClientEnv = mockStatic( KettleClientEnvironment.class );
          MockedStatic<KettleEnvironment> mockedKettleEnv = mockStatic( KettleEnvironment.class );
          MockedStatic<Util> mockedUtil = mockStatic( Util.class ) ) {

      // Execute & Verify - call protected static method directly
      KettleException exception = assertThrows( KettleException.class,
        () -> SystemManager.initKettleEnvironment( testDirectory ) );

      // Verify the exception message
      assertTrue( exception.getMessage().contains( "File does not exist" ) );

      // Note: Util.overridePlugin is NOT called because exception is thrown before reaching that code
    }
  }
}
