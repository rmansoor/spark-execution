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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Maps;
import com.pentaho.di.engine.spark.api.SparkOperationFactoryPluginRegistry;
import com.pentaho.di.engine.spark.plugintype.PrinterPluginType;
import com.pentaho.di.engine.spark.plugintype.SparkEnginePluginType;
import com.pentaho.di.engine.spark.plugintype.SparkOperationMappingPluginType;
import com.pentaho.di.engine.spark.util.Util;
import org.pentaho.di.core.Const;
import org.pentaho.di.core.KettleClientEnvironment;
import org.apache.spark.SparkEnv;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.compress.CompressionPluginType;
import org.pentaho.di.core.encryption.TwoWayPasswordEncoderPluginType;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.exception.KettleFileException;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.core.extension.ExtensionPointPluginType;
import org.pentaho.di.core.plugins.DatabasePluginType;
import org.pentaho.di.core.plugins.EnginePluginType;
import org.pentaho.di.core.plugins.ImportRulePluginType;
import org.pentaho.di.core.plugins.KettleLifecyclePluginType;
import org.pentaho.di.core.plugins.LifecyclePluginType;
import org.pentaho.di.core.plugins.PluginInterface;
import org.pentaho.di.core.plugins.PluginRegistry;
import org.pentaho.di.core.plugins.PluginTypeInterface;
import org.pentaho.di.core.plugins.PluginTypeListener;
import org.pentaho.di.core.plugins.StepPluginType;
import org.pentaho.di.core.row.value.ValueMetaPluginType;
import org.pentaho.di.core.service.ServiceProviderPluginType;
import org.pentaho.di.engine.api.Engine;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.platform.servicecoordination.api.IServiceBarrier;
import org.pentaho.platform.servicecoordination.impl.ServiceBarrierManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.spi.LoggingEventBuilder;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Singleton manager for execution environment resources. Ensures kettle environment has been properly loaded.
 * <p>
 * Created by hudak on 3/24/17.
 */
public class SystemManager {
  private static final Class<?> PKG = SystemManager.class;
  private static final Logger LOG = LoggerFactory.getLogger( SystemManager.class );
  public static final String SPARK_DRIVER_SERVICE_BARRIER_ID = "SPARK_DRIVER";

  /** System property key for the client ID used in KettleClientEnvironment.*/
  public static final String SYSTEM_PROPERTY_CLIENT_ID = "clientId";

  /** Default client ID for Spark executions, if none is provided. */
  public static final String CLIENT_ID_DEFAULT = "spark";
  /**
   * System property key for the Data Integration home directory.
   * @see org.pentaho.di.core.Const#getDIHomeDirectory()
   */
  public static final String SYSTEM_PROPERTY_DI_HOME = "DI_HOME";
  /**
   * System property key for the Kettle plugin base folders. This is an override for the default plugin folders logic
   *  {@link org.pentaho.di.core.plugins.PluginFolder#populateFolders(String) PluginFoler.populateFolders(String)}
   *  that checks some predefined locations from variable
   *  {@link org.pentaho.di.core.Const#DEFAULT_PLUGIN_BASE_FOLDERS Const.DEFAULT_PLUGIN_BASE_FOLDERS}.
   *
   * @see org.pentaho.di.core.Const#PLUGIN_BASE_FOLDERS_PROP
   */
  public static final String SYSTEM_PROPERTY_KETTLE_PLUGIN_BASE_FOLDERS = Const.PLUGIN_BASE_FOLDERS_PROP;
  /**
   * System property key for the Pentaho metastore folder. See user here:
   * {@link org.pentaho.di.core.Const#PENTAHO_METASTORE_FOLDER}
   */
  public static final String SYSTEM_PROPERTY_PENTAHO_METASTORE_FOLDER = Const.PENTAHO_METASTORE_FOLDER;
  public static final String SYSTEM_PROPERTY_SHARED_XML_FILE = Const.KETTLE_SHARED_OBJECTS;

  /** System property key for the archive directory name for the metastore. */
  private static final String SYSTEM_PROPERTY_ARCHIVE_DIR_NAME_METASTORE = "archiveDirNameMetastore";
  /** System property key for the archive directory name for the executor. */
  private static final String SYSTEM_PROPERTY_ARCHIVE_DIR_EXECUTOR = "archiveDirNameExecutor";
  @VisibleForTesting
  public static final AtomicReference<SystemManager> instance = new AtomicReference<>();

  // Message keys
  private static final String INITIALIZING_KETTLE_ENVIRONMENT = "SystemManager.InitializingKettleEnvironment";
  private static final String SETTING_KETTLE_CLIENT_ENVIRONMENT = "SystemManager.SettingKettleClientEnvironment";
  private static final String KETTLE_CLIENT_INIT_PHASE1 = "SystemManager.KettleClientInitPhase1";
  private static final String KETTLE_CLIENT_INIT_PHASE2 = "SystemManager.KettleClientInitPhase2";
  private static final String INITIALIZING_KETTLE_ENVIRONMENT_COMPLETE =
    "SystemManager.InitializingKettleEnvironmentComplete";
  private static final String UNABLE_TO_LOG_PLUGIN_REGISTRY = "SystemManager.UnableToLogPluginRegistry";
  private static final String SETTING_UP_EXECUTOR_ENVIRONMENT = "SystemManager.SettingUpExecutorEnvironment";
  private static final String NOT_SETTING_UP_EXECUTOR_ASSEMBLY = "SystemManager.NotSettingUpExecutorAssembly";
  private static final String SETTING_UP_METASTORE_ENVIRONMENT = "SystemManager.SettingUpMetastoreEnvironment";
  private static final String NOT_SETTING_UP_METASTORE_ASSEMBLY = "SystemManager.NotSettingUpMetastoreAssembly";
  private static final String FOUND_EXECUTOR_ARCHIVE_AT = "SystemManager.FoundExecutorArchiveAt";
  private static final String SETTING_SYSTEM_PROPERTY = "SystemManager.SettingSystemProperty";
  private static final String FOUND_METASTORE_ARCHIVE_AT = "SystemManager.FoundMetastoreArchiveAt";
  private static final String FOUND_SHARED_XML_FILE_AT = "SystemManager.FoundSharedXMLAt";
  private final AtomicReference<CompletableFuture<Void>> environmentInitialized = new AtomicReference<>();
  private final ConcurrentMap<String, CompletableFuture<Engine>> engineMap = Maps.newConcurrentMap();
  private final PrinterPluginType printerPluginType;

  protected SystemManager() {
    this( new PrinterPluginType() );
  }

  protected SystemManager( PrinterPluginType printerPluginType ) {
    if ( KettleEnvironment.isInitialized() ) {
      environmentInitialized.set( CompletableFuture.completedFuture( null ) );
    }
    this.printerPluginType = printerPluginType;
  }

  public static SystemManager getInstance() {
    return instance.updateAndGet( systemManager ->
      Optional.ofNullable( systemManager ).orElseGet( SystemManager::new )
    );
  }

  /**
   * Initializes the Kettle environment for Spark execution using the current working directory.
   *
   * @throws KettleException if initialization fails
   */
  protected static void initKettleEnvironment() throws KettleException {
    Path currentDir = Paths.get( "." );
    initKettleEnvironment( currentDir );
  }


  /**
   * Initializes the Kettle environment for Spark execution.
   * <p>
   * If the system property {@code isExecutor} is set to {@code true}, this method locates the executor assembly,
   * sets the {@code pentaho.user.dir} and {@code KETTLE_PLUGIN_BASE_FOLDERS} system properties to the appropriate
   * data integration directory, ensuring correct plugin loading and environment setup for executor nodes.
   *
   * @throws KettleException if initialization fails
   */
  protected static void initKettleEnvironment( Path directory ) throws KettleException {
    LOG.atInfo().log( BaseMessages.getString( PKG, INITIALIZING_KETTLE_ENVIRONMENT ) );
    setExecutorAssembly( directory );
    setMetastoreArchive( directory );

    selectLicenseRole();

    String clientId = System.getProperty( SYSTEM_PROPERTY_CLIENT_ID, CLIENT_ID_DEFAULT );

    LOG.atDebug().log( BaseMessages.getString( PKG, SETTING_KETTLE_CLIENT_ENVIRONMENT, clientId ) );
    KettleClientEnvironment.getInstance().setClient( KettleClientEnvironment.ClientType.OTHER );
    KettleClientEnvironment.getInstance().setClientID( clientId );

    LOG.atDebug().log( BaseMessages.getString( PKG, KETTLE_CLIENT_INIT_PHASE1 ) );
    KettleClientEnvironment.init( Arrays.asList(
      ValueMetaPluginType.getInstance(),
      DatabasePluginType.getInstance(),
      ExtensionPointPluginType.getInstance(),
      TwoWayPasswordEncoderPluginType.getInstance(),
      ServiceProviderPluginType.getInstance() )
    );

    LOG.atDebug().log( BaseMessages.getString( PKG, KETTLE_CLIENT_INIT_PHASE2 ) );
    KettleEnvironment.init( Arrays.asList(
      StepPluginType.getInstance(),
      EnginePluginType.getInstance(),
      SparkEnginePluginType.getInstance(),
      LifecyclePluginType.getInstance(),
      KettleLifecyclePluginType.getInstance(),
      ImportRulePluginType.getInstance(),
      CompressionPluginType.getInstance()
    ), false );

    LOG.atInfo().log( BaseMessages.getString( PKG, INITIALIZING_KETTLE_ENVIRONMENT_COMPLETE ) );
  }

  /** Names the licensing role of this JVM (org.pentaho.di.license.Role). Unset means a PDI process. */
  public static final String SYSTEM_PROPERTY_LICENSE_ROLE = "helix.license.role";
  public static final String LICENSE_ROLE_SPARK_DRIVER = "SPARK_DRIVER";
  public static final String LICENSE_ROLE_SPARK_EXECUTOR = "SPARK_EXECUTOR";
  private static final String SPARK_DRIVER_EXECUTOR_ID = "driver";

  /**
   * Tells the license check what this JVM is, before {@code KettleEnvironment.init} runs it: the Spark driver or a
   * Spark executor. Spark drivers and executors verify the license on their own JVM and take no process slot, because
   * the daemon counts the Spark application as one instance.
   * <p>
   * The daemon normally sets the role with a {@code -D} option, and that value is kept. This is the fallback for a
   * Spark JVM that was started another way. Nothing changes when the Kettle environment is already initialized
   * (for example Spoon or Carte running Spark in the same JVM), or when this JVM is not a Spark JVM.
   */
  protected static void selectLicenseRole() {
    if ( KettleEnvironment.isInitialized() || System.getProperty( SYSTEM_PROPERTY_LICENSE_ROLE ) != null ) {
      return;
    }
    SparkEnv sparkEnv = SparkEnv.get();
    String role = licenseRoleFor( sparkEnv == null ? null : sparkEnv.executorId() );
    if ( role != null ) {
      System.setProperty( SYSTEM_PROPERTY_LICENSE_ROLE, role );
      LOG.atDebug().log( "License role of this JVM: {}", role );
    }
  }

  /**
   * @param executorId the Spark executor id of this JVM ("driver" for the driver), or null outside Spark
   * @return the license role name, or null when this is not a Spark JVM
   */
  static String licenseRoleFor( String executorId ) {
    if ( executorId == null ) {
      return null;
    }
    return SPARK_DRIVER_EXECUTOR_ID.equals( executorId ) ? LICENSE_ROLE_SPARK_DRIVER : LICENSE_ROLE_SPARK_EXECUTOR;
  }

  /**
   * Sets up the executor assembly by locating the specified archive directory and configuring the
   * {@link #SYSTEM_PROPERTY_DI_HOME} and {@link #SYSTEM_PROPERTY_KETTLE_PLUGIN_BASE_FOLDERS} system properties.
   *
   * @param directory the base directory to search for the executor assembly
   * @throws KettleFileException if the executor assembly or its contents do not exist
   */
  protected static void setExecutorAssembly( Path directory ) throws KettleFileException {
    String archiveDirNameExecutor = System.getProperty( SYSTEM_PROPERTY_ARCHIVE_DIR_EXECUTOR, null );
    if ( archiveDirNameExecutor != null ) {
      LOG.atInfo().log( BaseMessages.getString( PKG, SETTING_UP_EXECUTOR_ENVIRONMENT ) );
      Path archiveExecutor = findArchive( directory, archiveDirNameExecutor );
      checkExists( archiveExecutor );
      Path dataIntegration = archiveExecutor.resolve( "data-integration" );
      checkExists( dataIntegration );
      LOG.atDebug().log( BaseMessages.getString( PKG, FOUND_EXECUTOR_ARCHIVE_AT, archiveExecutor.toAbsolutePath() ) );
      // Setting SYSTEM_PROPERTY_DI_HOME in case any code calls Const.getDIHomeDirectory()
      setSystemPropertyAndLog( SYSTEM_PROPERTY_DI_HOME, dataIntegration.toAbsolutePath().toString(), LOG.atDebug() );
      Path dataIntegrationPlugins = dataIntegration.resolve( "plugins" );
      checkExists( dataIntegrationPlugins );
      // Setting SYSTEM_PROPERTY_KETTLE_PLUGIN_BASE_FOLDERS due to Const.DEFAULT_PLUGIN_BASE_FOLDERS does not reevaluate
      // SYSTEM_PROPERTY_DI_HOME for each call.
      setSystemPropertyAndLog( SYSTEM_PROPERTY_KETTLE_PLUGIN_BASE_FOLDERS, dataIntegrationPlugins.toAbsolutePath().toString(),
        LOG.atDebug() );
    } else {
      LOG.atWarn().log( BaseMessages.getString( PKG, NOT_SETTING_UP_EXECUTOR_ASSEMBLY ) );
    }
  }

  /**
   * Sets up the metastore archive by locating the specified archive directory and configuring the
   * {@link #SYSTEM_PROPERTY_PENTAHO_METASTORE_FOLDER} system property.
   *
   * @param directory the base directory to search for the metastore archive
   * @throws KettleFileException if the metastore archive or its contents do not exist
   */
  protected static void setMetastoreArchive( Path directory ) throws KettleFileException {
    String archiveDirNameMetastore = System.getProperty( SYSTEM_PROPERTY_ARCHIVE_DIR_NAME_METASTORE, null );
    if ( archiveDirNameMetastore != null ) {
      LOG.atInfo().log( BaseMessages.getString( PKG, SETTING_UP_METASTORE_ENVIRONMENT ) );
      Path archiveMetastore = findArchive( directory, archiveDirNameMetastore );
      checkExists( archiveMetastore );
      Path pentahoMetastore = archiveMetastore.resolve( ".pentaho" );
      checkExists( pentahoMetastore );
      LOG.atDebug().log( BaseMessages.getString( PKG, FOUND_METASTORE_ARCHIVE_AT, archiveMetastore.toAbsolutePath() ) );

      setSystemPropertyAndLog( SYSTEM_PROPERTY_PENTAHO_METASTORE_FOLDER, pentahoMetastore.toAbsolutePath().toString(),
        LOG.atDebug() );
      Path sharedXmlFile = archiveMetastore.resolve( ".kettle/shared.xml" );
      if ( Files.exists( sharedXmlFile ) ) {
        LOG.atDebug().log( BaseMessages.getString( PKG, FOUND_SHARED_XML_FILE_AT, sharedXmlFile.toAbsolutePath() ) );
        setSystemPropertyAndLog( SYSTEM_PROPERTY_SHARED_XML_FILE, sharedXmlFile.toAbsolutePath().toString(), LOG.atDebug() );
      }
    } else {
      LOG.atWarn().log( BaseMessages.getString( PKG, NOT_SETTING_UP_METASTORE_ASSEMBLY ) );
    }
  }

  /**
   * Sets a system property and logs the action.
   *
   * @param key                 the system property key
   * @param value               the system property value
   * @param loggingEventBuilder the logging event builder for logging the action
   */
  protected static void setSystemPropertyAndLog( String key, String value, LoggingEventBuilder loggingEventBuilder ) {
    System.setProperty( key, value );
    if ( loggingEventBuilder != null ) {
      loggingEventBuilder.log( BaseMessages.getString( PKG, SETTING_SYSTEM_PROPERTY, key, value ) );
    }
  }

  /**
   * Finds the archive file in the specified folder.
   *
   * @param folder       the folder to search in
   * @param archiverName the name of the archive file
   * @return the path to the archive file
   */
  protected static Path findArchive( Path folder, String archiverName ) {
    return folder.resolve( archiverName );
  }

  /**
   * Checks if the specified file exists.
   *
   * @param file the path to the file to check
   * @throws KettleFileException if the file does not exist
   */
  protected static void checkExists( Path file ) throws KettleFileException {
    if ( !Files.exists( file ) ) {
      throw new KettleFileException( "File does not exist: " + file.toAbsolutePath() );
    }
  }

  /**
   * Ensures the Spark operation factory plugin registry is initialized before returning its instance.
   * <p>
   * This method calls {@link #initializeOnce()} to guarantee the Kettle environment and plugins are loaded,
   * then returns the {@link SparkOperationFactoryPluginRegistry} for Spark operation mappings.
   *
   * @return the SparkOperationFactoryPluginRegistry instance for Spark operation mappings
   */
  public SparkOperationFactoryPluginRegistry getOperationFactoryPluginRegistry() {
    initializeOnce();
    return SparkOperationMappingPluginType.getInstance();
  }

  /**
   * @return service barrier to used to block the main thread
   */
  public IServiceBarrier getServiceBarrier() {
    initializeOnce();
    return ServiceBarrierManager.LOCATOR.getManager().getServiceBarrier( SPARK_DRIVER_SERVICE_BARRIER_ID );
  }

  public void initializeOnce() {
    CompletableFuture<Void> future = new CompletableFuture<>();
    if ( environmentInitialized.compareAndSet( null, future ) ) {
      try {
        PluginRegistry.getInstance().addPluginListener( SparkEnginePluginType.class, new EngineTracker() );
        initKettleEnvironment();
        // ensure initialization of lazy singleton
        SparkOperationFactoryPluginRegistry pluginRegistry = SparkOperationMappingPluginType.getInstance();
        logPluginRegistry( pluginRegistry );
        future.complete( null );
      } catch ( Exception e ) {
        future.completeExceptionally( e );
      }
    }

    try {
      environmentInitialized.get().join();
    } catch ( CompletionException e ) {
      throw new IllegalStateException( e.getCause() );
    }
  }

  public CompletableFuture<Engine> loadEngine( String id ) {
    initializeOnce();
    return getEngineFuture( id );
  }

  private CompletableFuture<Engine> getEngineFuture( String id ) {
    return engineMap.computeIfAbsent( id, any -> new CompletableFuture<>() );
  }

  private class EngineTracker implements PluginTypeListener {
    @Override public void pluginAdded( Object serviceObject ) {
      PluginRegistry pluginRegistry = PluginRegistry.getInstance();
      PluginInterface pluginInterface = (PluginInterface) serviceObject;
      try {
        Engine engine = Objects.requireNonNull( pluginRegistry.loadClass( pluginInterface, Engine.class ) );
        for ( String id : pluginInterface.getIds() ) {
          getEngineFuture( id ).complete( engine );
        }
      } catch ( KettlePluginException e ) {
        for ( String id : pluginInterface.getIds() ) {
          getEngineFuture( id ).completeExceptionally( e );
        }
      }
    }

    @Override public void pluginRemoved( Object serviceObject ) {
      PluginInterface pluginInterface = (PluginInterface) serviceObject;
      for ( String id : pluginInterface.getIds() ) {
        engineMap.remove( id );
      }
    }

    @Override public void pluginChanged( Object serviceObject ) {
    }
  }

  /**
   * Logs the contents of the provided plugin registry using the configured printer plugin type.
   *
   * @param pluginRegistry the SparkOperationFactoryPluginRegistry instance to log
   */
  protected void logPluginRegistry( SparkOperationFactoryPluginRegistry pluginRegistry ) {
    if ( printerPluginType != null && pluginRegistry instanceof PluginTypeInterface pluginTypeInterface ) {
      try {
        printerPluginType.log( pluginTypeInterface );
      } catch ( KettleException e ) {
        LOG.atWarn().setCause( e ).log( BaseMessages.getString( PKG, UNABLE_TO_LOG_PLUGIN_REGISTRY ) );
      }
    }
  }

}
