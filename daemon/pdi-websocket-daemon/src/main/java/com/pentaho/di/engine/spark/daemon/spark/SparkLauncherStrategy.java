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

package com.pentaho.di.engine.spark.daemon.spark;

import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import com.pentaho.di.engine.spark.daemon.config.MessageLoader;
import com.pentaho.di.engine.spark.daemon.session.RequestData;
import com.pentaho.di.engine.spark.daemon.session.SessionTracker;
import com.pentaho.di.engine.spark.daemon.validation.ValidatorHelper;
import org.apache.commons.lang3.StringUtils;
import org.apache.spark.launcher.SparkAppHandle;
import org.apache.spark.launcher.SparkLauncher;
import org.pentaho.di.engine.api.remote.ExecutionRequest;
import org.pentaho.di.engine.model.ActingPrincipal;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.Principal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Created by ccaspanello on 1/31/2017.
 */
@Component
public class SparkLauncherStrategy implements SparkLaunchStrategy {

  private static final Logger LOG = LoggerFactory.getLogger( SparkLauncherStrategy.class );
  private static final String ENDPOINT_SRV = "/execution";
  private static final String ENV_PROPERTY_TRANSFORMATION_NAME = "Internal.Transformation.Name";
  private static final String DAEMON_DIR = "spark-execution-daemon";
  private static final String SPARK_CONF_DIR_NAME = "sparkConf";

  private static final String SPARK_HOME = "SPARK_HOME";
  private static final String SPARK_CONF_DIR = "SPARK_CONF_DIR";
  private static final String HADOOP_CONF_DIR = "HADOOP_CONF_DIR";
  private static final String HADOOP_USER_NAME = "HADOOP_USER_NAME";
  private static final String STEP_TUNING_OVERRIDE_FORCE_COALESCE_LIST = "STEP_TUNING_OVERRIDE_FORCE_COALESCE_LIST";

  private static final String JAR_EXT = ".jar";
  private static final String COMMA_DELIMITER = ",";

  private static final String KTAB_LOC = "keytabLocation=%s";
  private static final String KRB_PRINC = "kerberosPrincipal=%s";
  private static final String DRV_SEC_KTAB = "driver.security.keytabLocation=%s";
  private static final String DRV_SEC_PRINC = "driver.security.principal=%s";
  private static final String DSB_PRXY_USER = "disableProxyUser=%s";
  private static final String DRV_WSCK_MAX_BUF_SIZE = "driverWebsocketMaxMessageBufferSize=%s";
  private static final String DRV_MAX_LVNG_TOUT = "driverMaxLivingTimeout=%d";
  private static final String DRV_MAX_IDLE_TOUT = "driverMaxIdleTimeout=%d";
  private static final String MX_REQ_THREADS = "maxRequestThreads=%d";
  private static final String DRV_FIRST_REQUEST_TOUT = "driver.firstRequest.timeout=%d";
  private static final String DRV_SESSION_MONITOR_TIME_INTERVAL = "driver.session.monitor.time.interval=%d";

  //MESSAGE_LOADER
  private static final String SPARK_RUNNER_ERROR = "SparkRunner.UnexpectedError";
  private static final String SPARK_RUNNER_PRXY_USER_NOT_SPECIFIED = "SparkRunner.ProxyUserNotSpecifiedError";
  private static final String SPARK_RUNNER_PROXY_USER_NO_PRINC_WARN = "SparkRunner.ProxyUserNoPrincipalWarning";
  private static final String SPARK_RUNNER_NO_KEYTAB_WARN = "SparkRunner.NoKeyTabWarning";
  private static final String SPARK_RUNNER_PLUGIN_NOT_EXIST_ERROR = "SparkRunner.PluginNotExistError";
  private static final String SPARK_RUNNER_DIRECTORY_READ_ERROR = "SparkRunner.DirectoryReadError";
  private static final String SPARK_RUNNER_JAR_ALREADY_ADDED = "SparkRunner.JarAlreadyAddedMessage";
  //arguments
  private static final String ARG_PRINCIPAL = "--principal";
  private static final String ARG_KTAB = "--keytab";
  private static final String ARG_PRX_USER = "--proxy-user";
  private static final MessageLoader MESSAGE_LOADER = new MessageLoader( SparkLauncherStrategy.class );
  private final ApplicationProperties config;
  private final SparkConfigGenerator sparkConfigGenerator;
  private final SessionTracker sessionTracker;
  private final ExecutionRequestUtil executionRequestUtil;
  private final Function<Path, File> pathConverter;

  /**
   * Constructs a SparkLauncherStrategy with the specified dependencies.
   *
   * @param applicationProperties the application configuration properties
   * @param sparkConfigGenerator the generator for Spark configuration files
   * @param sessionTracker the tracker for managing session data
   * @param pathConverter the function to convert Path objects to File objects
   */
  SparkLauncherStrategy( ApplicationProperties applicationProperties, SparkConfigGenerator sparkConfigGenerator,
               SessionTracker sessionTracker, ExecutionRequestUtil executionRequestUtil1,
               Function<Path, File> pathConverter ) {
    this.config = applicationProperties;
    this.sparkConfigGenerator = sparkConfigGenerator;
    this.sessionTracker = sessionTracker;
    this.executionRequestUtil = executionRequestUtil1;
    this.pathConverter = pathConverter;
  }

  /**
   * Executes a Spark application based on the provided execution request.
   * <p>
   * This method sets up the Spark environment, including configuration directories,
   * JAR dependencies, and environment variables, then launches the Spark application.
   * </p>
   *
   * @param executionRequest the request containing transformation details and parameters
   * @return a SparkAppHandle that can be used to monitor the application's state
   * @throws IOException if an error occurs during Spark application setup or launch
   */
  @Override
  public SparkAppHandle launch( ExecutionRequest executionRequest ) throws IOException {

    try {
      String requestId = executionRequest.getRequestId();
      RequestData requestData = sessionTracker.getRequestData( requestId );

      Path dataIntegrationHome = Paths.get( config.getSparkApp() );
      Path confDir = dataIntegrationHome.resolve( DAEMON_DIR ).resolve( SPARK_CONF_DIR_NAME );

      if ( config.isWriteConfigForEachRequest() ) {
        confDir = confDir.resolve( requestId );
        /* Only set the conf dir in the RequestData
         *  if we want it deleted after the run by
         *  the RemoveConfDirSessionTrackerEvent
         */
        requestData.setConfDir( confDir );
      }

      //Include Plugin jars
      List<Path> additionalJarFolderPaths = getAdditionalJarFolderPaths( dataIntegrationHome, config.getAdditionalJarFolderList() );

      Path extralibPath = getExtraLibPath();

      Map<String, String> env = mapConfigToEnvironment( confDir );

      SparkLauncher sparkLauncher = new SparkLauncher( env );

      buildSparkLauncher( sparkLauncher, executionRequest, dataIntegrationHome, confDir, additionalJarFolderPaths, extralibPath );

      return sparkLauncher.startApplication();
    } catch ( IOException e ) {
      throw new IOException( MESSAGE_LOADER.get( SPARK_RUNNER_ERROR ), e );
    }
  }

  /**
   * Configures and builds a SparkLauncher with all necessary settings and dependencies.
   * <p>
   * This method sets up the Spark launcher with deployment mode, master URL, application name,
   * configuration files, JAR dependencies, security arguments, and application arguments.
   * </p>
   *
   * @param sparkLauncher the SparkLauncher instance to configure
   * @param executionRequest the execution request containing transformation details
   * @param dataIntegrationHome the root directory of the data integration installation
   * @param confDir the directory containing Spark configuration files
   * @param additionalJarFolderPaths list of paths containing additional JAR files
   * @param extralibPath optional path to extra library directory
   * @return the configured SparkLauncher instance
   * @throws IOException if an error occurs while reading JARs or configuration files
   */
  protected SparkLauncher buildSparkLauncher( SparkLauncher sparkLauncher, ExecutionRequest executionRequest,
                                              Path dataIntegrationHome, Path confDir, List<Path> additionalJarFolderPaths, Path extralibPath )
    throws IOException {

    String requestId = executionRequest.getRequestId();
    Principal principal = executionRequest.getActingPrincipal();
    String transformationName = executionRequestUtil.getTransformationName( executionRequest );

    sparkLauncher.setDeployMode( config.getSparkDeployMode() );
    sparkLauncher.setMaster( config.getSparkMaster() );
    sparkLauncher.directory( toFile( dataIntegrationHome ) );
    sparkLauncher.setAppName( transformationName );

    List<String> jars = getAllJars( additionalJarFolderPaths, extralibPath );

    sparkConfigGenerator
      .createSparkDefaults( requestId, confDir, jars,
        executionRequest.getParameters(), executionRequest.getEnvironment() );

    // Set Spark Engine jar from configuration
    sparkLauncher.setAppResource( config.getSparkAppJar() );

    sparkLauncher.setMainClass( config.getSparkAppClass() );

    driverArguments( config, requestId ).forEach( sparkLauncher::addAppArgs );

    addSparkSecurityArgs( principal, sparkLauncher );

    sparkLauncher.setVerbose( config.isSparkAppVerbose() );

    return sparkLauncher;
  }

  /**
   * Converts a Path object to a File object using the configured path converter.
   * <p>
   * This method uses the pathConverter function to handle different file system implementations.
   * </p>
   *
   * @param path the path to convert
   * @return the File representation of the path
   */
  protected File toFile( Path path ) {
    return pathConverter.apply( path );
  }


  /**
   * Retrieves the path to the extra library directory from configuration.
   * <p>
   * Returns the extra library path if it is configured and not blank, otherwise returns null.
   * Unlike additional JAR folder paths, the extra library path is not forced to be relative
   * to the data integration home directory.
   * </p>
   *
   * @return the Path to the extra library directory, or null if not configured
   */
  protected Path getExtraLibPath() {
    return Optional.ofNullable( config.getExtraLib() )
      .filter( StringUtils::isNotBlank )
      // NOTE: extraLib is not forced to be relative to dataIntegrationHome like additionalJarFolderPaths
      .map( Paths::get )
      .orElse( null );
  }

  /**
   * Parses and resolves additional JAR folder paths from a comma-delimited string.
   * <p>
   * This method takes a comma-separated list of folder names, trims each entry,
   * and resolves them relative to the data integration home directory.
   * </p>
   *
   * @param dataIntegrationHome the root directory of the data integration installation
   * @param additionalJarFolderList comma-delimited string of folder names
   * @return a list of resolved Path objects, or an empty list if the input is null or blank
   */
  protected List<Path> getAdditionalJarFolderPaths( Path dataIntegrationHome, String additionalJarFolderList ) {
    return Optional.ofNullable( additionalJarFolderList )
      .filter( StringUtils::isNotBlank )
      .map( nonBlankAdditionalJarFolderList -> Arrays.stream( nonBlankAdditionalJarFolderList.split( COMMA_DELIMITER ) )
        .filter( StringUtils::isNotBlank )
        .map( String::trim )
        .map( jarFolder -> dataIntegrationHome.resolve( jarFolder ) )
        .collect( Collectors.toList() ) )
      .orElse( new ArrayList<>() );
  }

  /**
   * Collects all JAR file paths from the specified directories.
   * <p>
   * This method combines additional JAR folder paths and the extra library path,
   * then retrieves unique JAR files to avoid duplicate dependencies in the Spark context.
   * </p>
   *
   * @param additionalJarFolderPaths list of paths to directories containing JAR files
   * @param extralibPath optional path to an extra library directory
   * @return a list of absolute path strings for all unique JAR files
   * @throws IOException if an error occurs while reading directories
   */
  protected List<String> getAllJars( List<Path> additionalJarFolderPaths, Path extralibPath )
    throws IOException {
    //Include Plugin jars

    //Include jars in this extra folder.
    List<Path> allJarPaths = new ArrayList<>( additionalJarFolderPaths );
    if ( extralibPath != null ) {
      allJarPaths.add( extralibPath );
    }

    /* Spark gives errors if same jars (present in both lib and plugin directories or different plugin directories)
       are added to the Spark Context.
       alreadyAddedJars is used to track the jars that have been added and avoid duplicates. */
    return getUniqueJarStrings( allJarPaths );
  }

  /**
   * Retrieves unique JAR file paths as strings from the specified directories.
   * <p>
   * This method finds all unique JAR files in the given directories and converts
   * their paths to absolute path strings.
   * </p>
   *
   * @param jarFolderPaths list of paths to directories containing JAR files
   * @return a list of absolute path strings for all unique JAR files
   * @throws IOException if an error occurs while reading directories
   */
  protected List<String> getUniqueJarStrings( List<Path> jarFolderPaths ) throws IOException {
    List<Path> uniqueJarPaths = getUniqueJarPaths( jarFolderPaths );
    return uniqueJarPaths.stream().map( jar -> jar.toAbsolutePath().toString() ).collect( Collectors.toList() );
  }

  /**
   * Retrieves unique JAR file paths from the specified directories.
   * <p>
   * This method prevents duplicate JAR files from being added to the Spark context
   * by tracking JAR file names that have already been seen. Spark gives errors if
   * the same JARs are added multiple times.
   * </p>
   *
   * @param jarFolderPaths list of paths to directories containing JAR files
   * @return a list of Path objects for all unique JAR files
   * @throws IOException if an error occurs while reading directories
   */
  protected List<Path> getUniqueJarPaths( List<Path> jarFolderPaths ) throws IOException {
    List<Path> jars = new ArrayList<>();
    Set<String> seenJarNames = new LinkedHashSet<>();
    for ( Path jarFolderPath : jarFolderPaths ) {
      addAdditionalUniqueJars( jarFolderPath, jars, seenJarNames );
    }
    return jars;
  }

  /**
   * Constructs a list of jar paths with unique names that are needed to be loaded in spark context.
   *
   * @param dirPath      The directory path where the jars are located. Values come from application.properties
   * @param jars         List to which the jar paths will be added.
   * @param seenJarNames Set to track already added jar names to avoid duplicates.
   * @throws IOException If the directory does not exist or is not a directory,
   *                     or if an I/O error occurs while reading the directory.
   */
  protected void addAdditionalUniqueJars( Path dirPath, List<Path> jars, Set<String> seenJarNames )
    throws IOException {
    if ( !Files.exists( dirPath ) || !Files.isDirectory( dirPath ) ) {
      throw new IOException( MESSAGE_LOADER.get( SPARK_RUNNER_PLUGIN_NOT_EXIST_ERROR, dirPath.toAbsolutePath() ) );
    }
    try ( Stream<Path> jarStream = Files.walk( dirPath ) ) {
      jarStream.filter( path -> path.toString().endsWith( JAR_EXT ) )
        .forEach( path -> {
          String name = path.getFileName().toString();
          // Check if the jar is already added to avoid duplicates
          if ( seenJarNames.add( name ) ) {
            jars.add( path );
          } else {
            LOG.debug( MESSAGE_LOADER.get( SPARK_RUNNER_JAR_ALREADY_ADDED, name ) );
          }
        } );
    } catch ( IOException e ) {
      throw new IOException( MESSAGE_LOADER.get( SPARK_RUNNER_DIRECTORY_READ_ERROR, dirPath.toAbsolutePath() ), e );
    }
  }


  /**
   * Adds security-related arguments to the Spark launcher.
   * <p>
   * This method configures Kerberos authentication for the Spark application.
   * If proxy user is disabled, it uses the configured principal and keytab.
   * If proxy user is enabled, it sets the proxy user from the acting principal.
   * </p>
   *
   * @param actingPrincipal the principal on whose behalf the application is executing
   * @param sparkLauncher the SparkLauncher instance to configure
   * @throws IOException if security properties are not properly configured or if the keytab file is not found
   */
  void addSparkSecurityArgs( Principal actingPrincipal, SparkLauncher sparkLauncher ) throws IOException {
    if ( !hasSecurityProperties() ) {
      return;
    }

    String keytab = config.getKeytab();
    if ( new File( keytab ).exists() ) {
      if ( config.isDisableProxyUser() ) {
        sparkLauncher.addSparkArg( ARG_PRINCIPAL, config.getKerberosPrincipal() );
        sparkLauncher.addSparkArg( ARG_KTAB, keytab );
      } else {
        if ( ActingPrincipal.ANONYMOUS.equals( actingPrincipal ) ) {
          throw new IOException( MESSAGE_LOADER.get( SPARK_RUNNER_PRXY_USER_NOT_SPECIFIED ) );
        }
        sparkLauncher.addSparkArg( ARG_PRX_USER, actingPrincipal.getName() );
      }
    }
  }

  /**
   * Checks if the required security properties are configured.
   * <p>
   * This method validates that both the Kerberos principal and keytab are properly configured.
   * It logs warnings if either property is missing.
   * </p>
   *
   * @return true if both keytab and principal (when proxy user is disabled) are configured, false otherwise
   */
  boolean hasSecurityProperties() {

    if ( config.isDisableProxyUser() && config.getKerberosPrincipal() == null ) {
      LOG.warn( MESSAGE_LOADER.get( SPARK_RUNNER_PROXY_USER_NO_PRINC_WARN ) );
      return false;
    }
    if ( config.getKeytab() == null ) {
      LOG.warn( MESSAGE_LOADER.get( SPARK_RUNNER_NO_KEYTAB_WARN ) );
      return false;
    }
    return true;
  }

  /**
   * Maps application configuration properties to environment variables for the Spark application.
   * <p>
   * This method creates a map of environment variables that will be passed to the Spark launcher,
   * including Spark, Hadoop, and Hive configuration settings.
   * </p>
   *
   * @param confDir the directory containing Spark configuration files
   * @return a map of environment variable names to their values
   */
  protected Map<String, String> mapConfigToEnvironment( Path confDir ) {
    HashMap<String, String> configMap = new HashMap<>();

    configMap.put( SPARK_HOME, config.getSparkHome() );
    configMap.put( SPARK_CONF_DIR, confDir.toAbsolutePath().toString() );
    configMap.put( HADOOP_CONF_DIR, config.getHadoopConfDir() );
    configMap.put( HADOOP_USER_NAME, config.getHadoopUser() );
    configMap.put( STEP_TUNING_OVERRIDE_FORCE_COALESCE_LIST,
      String.valueOf( config.isStepTuningOverrideForceCoalesceList() ) );
    // reaches a driver started in client mode; cluster drivers and executors get it through spark properties
    if ( StringUtils.isNotBlank( config.getLicenseActivation() ) ) {
      configMap.put( SparkConfigGenerator.LICENSE_ENV, config.getLicenseActivation().trim() );
    }
    // S2: the callback token and CA reach a client-mode driver; cluster drivers get them through spark properties
    String token = com.crosswalkdata.di.engine.spark.daemon.DriverToken.expected( config.getDriverTokenSecretRef() );
    if ( token != null ) {
      configMap.put( com.crosswalkdata.di.engine.spark.daemon.DriverToken.ENV, token );
    }
    if ( StringUtils.isNotBlank( config.getDriverCa() ) ) {
      configMap.put( com.crosswalkdata.di.engine.spark.daemon.DriverToken.CA_ENV, config.getDriverCa().trim() );
    }
    return configMap;
  }
  /**
   * The driver's program arguments (SparkWebSocketMain): request ID, the daemon's websocket URL, security settings and
   * the session timeouts. Shared by every launch strategy, so the driver starts the same way wherever it runs.
   */
  public static java.util.List<String> driverArguments( ApplicationProperties config, String requestId ) {
    return java.util.List.of(
      requestId,
      config.getWebsocketURL() + ( ENDPOINT_SRV ),
      String.format( KTAB_LOC, config.getKeytab() ), // proxy keytab
      String.format( KRB_PRINC, config.getKerberosPrincipal() ), // proxy principal
      String.format( DRV_SEC_KTAB, config.getDriverSecurityKeytabLocation() ),
      String.format( DRV_SEC_PRINC, config.getDriverSecurityPrincipal() ),
      String.format( DSB_PRXY_USER, config.isDisableProxyUser() ),
      String.format( DRV_WSCK_MAX_BUF_SIZE, config.getDriverWebsocketMaxMessageBufferSize() ),
      String.format( DRV_MAX_LVNG_TOUT, ValidatorHelper.getTimeAsMs( config.getDriverSessionMaxLiving() ) ),
      String.format( DRV_MAX_IDLE_TOUT, ValidatorHelper.getTimeAsMs( config.getDriverSessionMaxIdle() ) ),
      String.format( MX_REQ_THREADS, config.getMaxRequestThreads() ),
      String.format( DRV_FIRST_REQUEST_TOUT, ValidatorHelper.getTimeAsMs( config.getDriverFirstRequestTimeout() ) ),
      String.format( DRV_SESSION_MONITOR_TIME_INTERVAL,
        ValidatorHelper.getTimeAsMs( config.getDriverSessionMonitorTimeInterval() ) ) );
  }


}
