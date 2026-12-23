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

import com.google.common.annotations.VisibleForTesting;
import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import com.pentaho.di.engine.spark.daemon.config.MessageLoader;
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.SparkResourceManagerService;
import com.pentaho.di.engine.spark.daemon.session.RequestData;
import com.pentaho.di.engine.spark.daemon.session.SessionTracker;
import com.pentaho.di.engine.spark.daemon.spark.util.PathUtils;
import com.pentaho.di.engine.spark.daemon.validation.ValidatorHelper;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.IntSupplier;
import java.util.stream.Collectors;

/**
 * This class generates Spark default Configuration file containing all the spark configuration.
 * <p>
 * Spark configuration is sourced exclusively from native {@code spark.*} properties
 * (in order of precedence, lowest first):
 * <ul>
 *   <li>Server side - User-defined spark properties in application.properties file </li>
 *   <li>client-side - The user's PDI environment variables </li>
 *   <li>client-side - Parameters and variables stored in the PDI transformation .ktr file </li>
 * </ul>
 * <p>
 * Additionally, certain system-managed properties are enriched programmatically, including
 * {@code spark.jars}, {@code spark.driver.extraJavaOptions}, and
 * {@code spark.executor.extraJavaOptions}.
 */
@Component
public class SparkConfigGenerator {

  public static final String DEBUG_TEMPLATE =
    "-Xdebug -Djava.net.preferIPv4Stack=true -agentlib:jdwp=transport=dt_socket,server=y,suspend=%s,address=*:%s";
  private static final Logger LOG = LoggerFactory.getLogger( SparkConfigGenerator.class );
  private static final MessageLoader MESSAGE_LOADER = new MessageLoader( SparkConfigGenerator.class );
  private static final String SPARK_DEFAULT_FILE = "spark-defaults.conf";
  private static final String SPARK_CONFIGURATION = "Spark Configuration";
  private static final String SPARK_PROP_PREFIX = "spark.";
  private static final String WHITE_SPACE = " ";
  private static final String COMMA = ",";
  private static final String Y_LWR = "y";
  private static final String N_LWR = "n";

  //Spark properties
  private static final String SPARK_PRPTY_JARS = "spark.jars";
  private static final String SPARK_PRPTY_EXEC_EXTRA_JOPTS = "spark.executor.extraJavaOptions";
  private static final String SPARK_PRPTY_DRV_EXTRA_JOPTS = "spark.driver.extraJavaOptions";

  //Spark global settings setter
  private static final String SPARK_PRPTY_SETTER_SYSTEM_PROPERTIES = "SparkConfigGenerator.SystemDefinedProperties";
  private static final String SPARK_PRPTY_SETTER_APP_PROPERTIES = "SparkConfigGenerator.ApplicationProperties";
  private static final String SPARK_PRPTY_SETTER_KTR_PARAMS = "SparkConfigGenerator.TransformationParameters";
  private static final String SPARK_PRPTY_SETTER_KETTLE_ENVIRONMENT = "SparkConfigGenerator.KettleEnvironment";

  //messages
  private static final String UNABLE_CREATE_KETTLE_CONF = "SparkConfigGenerator.UnableToCreateKettleConfError";
  private static final String PRPTY_BLACK_LISTED = "SparkConfigGenerator.WarnBlackListedProperty";

  //args
  private static final String ARG_CLIENT_ID = "-DclientId=";
  private static final String CLIENT_ID_EXECUTOR = "spark-executor";
  private static final String CLIENT_ID_DRIVER = "spark-driver";
  private static final String ARG_JAVA_LOCALE = "-Djava.locale.providers=COMPAT,SPI";
  private static final String ARG_ARCHIVE_DIR_NAME_METASTORE = "-DarchiveDirNameMetastore=";
  private static final String ARG_ARCHIVE_DIR_EXECUTOR = "-DarchiveDirNameExecutor=";

  @Autowired
  private ApplicationProperties config;

  @Autowired
  private SessionTracker sessionTracker;

  @Autowired
  private SparkResourceManagerService sparkResourceManagerService;

  /**
   * Creates the spark default configuration file containing configuration properties to pass to spark.
   *
   * @param requestId                - the request Id
   * @param confDir                  - the directory to write the spark defaults configuration file
   * @param jars                     - list of dependency jars to pass to spark
   * @param pdiParametersProperties  - the PDI parameters
   * @param pdiEnvironmentProperties - the PDI environment variables
   */
  public void createSparkDefaults( String requestId, Path confDir, List<String> jars,
                                   Map<String, Object> pdiParametersProperties,
                                   Map<String, Object> pdiEnvironmentProperties ) {
    try {
      boolean overwriteConfig = config.isOverwriteConfig();
      if ( Files.exists( confDir ) ) {
        if ( overwriteConfig ) {
          PathUtils.deleteDirectory( confDir );
        } else {
          return;
        }
      }

      Files.createDirectories( confDir );
      Path conf = getConfFile( confDir );
      Files.createFile( conf );
      Properties properties = new Properties();

      // get final list of all spark properties that have been set from all the data sources.
      Map<String, String> allSparkProperties =
        this.getAllSparkProperties( requestId, jars, pdiParametersProperties,
          pdiEnvironmentProperties );

      // Allow the resource manager to add any manager-specific Spark properties
      // (e.g. Kubernetes pod labels for request-id-based pod identification).
      sparkResourceManagerService.enrichSparkProperties( allSparkProperties, requestId );

      // add all spark properties to default config properties
      for ( Map.Entry<String, String> propEntry : allSparkProperties.entrySet() ) {
        properties.put( propEntry.getKey(), propEntry.getValue() );
      }

      OutputStream outputStream = Files.newOutputStream( conf );
      properties.store( outputStream, SPARK_CONFIGURATION );
      outputStream.close();
    } catch ( IOException e ) {
      throw new DaemonException( MESSAGE_LOADER.get( UNABLE_CREATE_KETTLE_CONF ), e );
    }
  }

  @VisibleForTesting
  Path getConfFile( Path confDir ) {
    return confDir.resolve( SPARK_DEFAULT_FILE );
  }

  /**
   * Generates the system-managed executor extra java options string.
   * These are internal flags required by AEL (clientId, locale, archive dirs, debug).
  *
   * @param userExecutorOpts user-supplied executor Java options (may be empty)
   * @return system-managed executor extra java options with user options prepended
   */
  protected String executorExtraJavaOptions( String userExecutorOpts ) {
    StringBuilder sb = new StringBuilder();

    // Add user-supplied options first (if non-blank)
    if ( StringUtils.isNotBlank( userExecutorOpts ) ) {
      sb.append( userExecutorOpts ).append( WHITE_SPACE );
    }

    // Append system-managed flags last so they take precedence
    sb.append( ARG_CLIENT_ID ).append( CLIENT_ID_EXECUTOR ).append( WHITE_SPACE )
      .append( ARG_JAVA_LOCALE ).append( WHITE_SPACE );

    // for client mode, there are no executors, so this will have no effect
    conditionallyAddArchiveDirNames( sb, true );
    conditionallyAddDebugOptions( sb, config::getExecutorDebugPort );

    return sb.toString().trim();
  }

  /**
   * Generates the system-managed driver extra java options string.
   * These are internal flags required by AEL (clientId, locale, archive dirs, debug).
   *
   * @param userDriverOpts user-supplied driver Java options (may be empty)
   * @return system-managed driver extra java options with user options prepended
   */
  protected String driverExtraJavaOptions( String userDriverOpts ) {
    StringBuilder sb = new StringBuilder();

    // Add user-supplied options first (if non-blank)
    if ( StringUtils.isNotBlank( userDriverOpts ) ) {
      sb.append( userDriverOpts ).append( WHITE_SPACE );
    }

    // Append system-managed flags last so they take precedence
    sb.append( ARG_CLIENT_ID ).append( CLIENT_ID_DRIVER ).append( WHITE_SPACE )
      .append( ARG_JAVA_LOCALE ).append( WHITE_SPACE );

    // for client mode, spark doesn't transfer archives for driver and client machine should have them already
    conditionallyAddArchiveDirNames( sb, !isClientMode() );
    conditionallyAddDebugOptions( sb, config::getDriverDebugPort );

    return sb.toString().trim();
  }

  /**
   * Conditionally adds debug options to the java options string builder
   *
   * @param sb                - the string builder to add debug options to
   * @param supplierDebugPort - supplier for the debug port
   * @return the string builder with debug options added if applicable
   */
  protected StringBuilder conditionallyAddDebugOptions( StringBuilder sb, IntSupplier supplierDebugPort ) {
    if ( supplierDebugPort.getAsInt() > -1 ) {
      sb.append(
          String.format( DEBUG_TEMPLATE, config.getSuspendDebug() ? Y_LWR : N_LWR, supplierDebugPort.getAsInt() ) )
        .append( WHITE_SPACE );
    }
    return sb;
  }

  /**
   * Conditionally adds archive directory names to the java options string builder.
   * {@link com.pentaho.di.engine.spark.SystemManager SystemManger} will handle setting relevant system properties if
   * the java options are set.
   *
   * @param sb                              - the string builder to add archive directory names to
   * @param isArchivesSupportedByDeployMode - boolean to determine if to add archives
   * @return the string builder with archive directory names added if applicable
   * @see com.pentaho.di.engine.spark.SystemManager#setExecutorAssembly(Path)
   * @see com.pentaho.di.engine.spark.SystemManager#setMetastoreArchive(Path)
   */
  protected StringBuilder conditionallyAddArchiveDirNames( StringBuilder sb,
                                                           boolean isArchivesSupportedByDeployMode ) {
    if ( isArchivesSupportedByDeployMode && StringUtils.isNotBlank( config.getArchiveDirNameMetastore() ) ) {
      sb.append( ARG_ARCHIVE_DIR_NAME_METASTORE ).append( config.getArchiveDirNameMetastore() )
        .append( WHITE_SPACE );
    }
    if ( isArchivesSupportedByDeployMode && StringUtils.isNotBlank( config.getArchiveDirNameExecutor() ) ) {
      sb.append( ARG_ARCHIVE_DIR_EXECUTOR ).append( config.getArchiveDirNameExecutor() )
        .append( WHITE_SPACE );
    }
    return sb;
  }

  /**
   * Determines if the spark deploy mode is client
   *
   * @return true if client mode, false otherwise
   */
  protected boolean isClientMode() {
    return ValidatorHelper.DEPLOY_MODE_CLIENT.equalsIgnoreCase( config.getSparkDeployMode() );
  }

  /**
   * Returns the final list of all spark properties that have been set from all the data sources.  All blacklisted spark
   * properties will be removed from final list returned.
   * <p>
   * Precedence order (lowest to highest):
   * <ol>
   *   <li>spark.* properties in application.properties</li>
   *   <li>PDI environment variables</li>
   *   <li>KTR parameters</li>
   * </ol>
   * System-generated properties (spark.jars, enriched extraJavaOptions) are applied after user-defined properties
   * and cannot be blacklisted.
   *
   * @param requestId                - Request Id
   * @param jars                     - list of dependency jars to pass to spark
   * @param pdiParametersProperties  - the PDI parameters
   * @param pdiEnvironmentProperties - the PDI environment variables
   * @return map of all spark properties from all the data sources.  This map will have any blacklisted properties
   * removed.
   */
  private Map<String, String> getAllSparkProperties( String requestId,
                                                     List<String> jars,
                                                     Map<String, Object> pdiParametersProperties,
                                                     Map<String, Object> pdiEnvironmentProperties ) {
    Map<String, String> allSparkProperties = new ConcurrentHashMap<>();
    Map<String, String> blackListedSparkProperties = new ConcurrentHashMap<>();
    Map<String, String> sparkPropertiesFromPdiEnvironment;
    Map<String, String> sparkPropertiesFromPdiParameters;
    Map<String, String> sparkPropertiesFromAppPropertiesUserDefined;
    Map<String, String> systemSparkProperties;

    // get the spark properties from the different data sources.
    sparkPropertiesFromAppPropertiesUserDefined = config.userDefinedSparkProperties();
    sparkPropertiesFromPdiEnvironment = this.getSparkPropertiesFromMap( pdiEnvironmentProperties );
    sparkPropertiesFromPdiParameters = this.getSparkPropertiesFromMap( pdiParametersProperties );

    // Add all the spark properties from each source.  In order of precedence (lowest - highest).
    // So, property sources of higher precedence will overwrite properties from sources of lower precedence.
    this.addAllSparkProperties( requestId,
      sparkPropertiesFromAppPropertiesUserDefined,
      allSparkProperties,
      blackListedSparkProperties,
      true, MESSAGE_LOADER.get( SPARK_PRPTY_SETTER_APP_PROPERTIES ) );

    this.addAllSparkProperties( requestId,
      sparkPropertiesFromPdiEnvironment,
      allSparkProperties,
      blackListedSparkProperties,
      true, MESSAGE_LOADER.get( SPARK_PRPTY_SETTER_KETTLE_ENVIRONMENT ) );

    this.addAllSparkProperties( requestId,
      sparkPropertiesFromPdiParameters,
      allSparkProperties,
      blackListedSparkProperties,
      true, MESSAGE_LOADER.get( SPARK_PRPTY_SETTER_KTR_PARAMS ) );

    // Build system-generated properties AFTER all user properties are resolved, so we can append
    // the user-supplied extraJavaOptions with our system-managed flags instead of overwriting them.
    systemSparkProperties = this.getSystemSparkProperties( jars, allSparkProperties );

    this.addAllSparkProperties( requestId,
      systemSparkProperties,
      allSparkProperties,
      blackListedSparkProperties,
      false,
      MESSAGE_LOADER.get( SPARK_PRPTY_SETTER_SYSTEM_PROPERTIES ) );

    if ( !blackListedSparkProperties.isEmpty() ) {
      // Log the fact that we have removed blacklisted properties and which properties
      LOG.atWarn().log( MESSAGE_LOADER.get( PRPTY_BLACK_LISTED, blackListedSparkProperties ) );
    }

    return allSparkProperties;
  }

  /**
   * Adds a map of spark properties to a combined map of spark properties.  If removeBlacklistedProperties == true, it
   * will remove blacklisted properties from the source properties map before adding it to the combined properties map
   *
   * @param requestId                     - Request ID
   * @param sparkPropertiesToAdd          - Ths source map of spark properties to add
   * @param allSparkProperties            - the combined map of spark properties.  After this method ends, this map will
   *                                      have the source properties added to it.
   * @param allBlacklistedSparkProperties - the combined map of blacklistedProperties.  After this method ends, this map
   *                                      will have any properties that were blacklisted from the source properties map
   *                                      added to it.
   * @param removeBlacklistedProperties   - indicates whether to remove blacklisted properties before adding them.
   */
  private void addAllSparkProperties( String requestId,
                                      Map<String, String> sparkPropertiesToAdd,
                                      Map<String, String> allSparkProperties,
                                      Map<String, String> allBlacklistedSparkProperties,
                                      boolean removeBlacklistedProperties, String label ) {
    Map<String, String> blackListedSparkProperties = null;

    // remove all user-defined spark properties that have been blacklisted before adding the properties to the list.
    if ( removeBlacklistedProperties ) {
      blackListedSparkProperties = this.removeBlacklistedSparkProperties( sparkPropertiesToAdd );
    }

    allSparkProperties.putAll( sparkPropertiesToAdd );

    //if not system properties, capture for logging
    if ( removeBlacklistedProperties ) {
      populateConfigSetterMap( requestId, sparkPropertiesToAdd, label );
    }

    if ( removeBlacklistedProperties
      && allBlacklistedSparkProperties != null
      && !blackListedSparkProperties.isEmpty() ) {
      allBlacklistedSparkProperties.putAll( blackListedSparkProperties );
    }
  }

  /**
   * Returns a map of system-generated spark properties. These are properties that AEL manages
   * programmatically and cannot be fully controlled by user configuration alone.
   * <p>
   * System-generated properties include:
   * <ul>
   *   <li>{@code spark.jars} - assembled from the dependency jar list</li>
   *   <li>{@code spark.driver.extraJavaOptions} - system flags (clientId, locale, debug, archives)
   *       merged with the user-supplied value</li>
   *   <li>{@code spark.executor.extraJavaOptions} - system flags (clientId, locale, debug, archives)
   *       merged with the user-supplied value</li>
   * </ul>
   * <p>
   * The user-supplied extraJavaOptions (already resolved from application.properties, PDI env vars,
   * and KTR params) are placed before the system-managed flags, and the system-managed flags are
   * appended last so that both are present in the final configuration and the system-managed values
   * take precedence.
   *
   * @param jars                   - list of dependency jars to pass to spark
   * @param resolvedUserProperties - the already-resolved user spark properties (from all precedence sources)
   * @return Map of system-generated spark properties
   */
  protected Map<String, String> getSystemSparkProperties( List<String> jars,
                                                          Map<String, String> resolvedUserProperties ) {
    Map<String, String> systemSparkProperties = new ConcurrentHashMap<>();

    // Merge system-managed flags with any user-supplied extraJavaOptions
    String userDriverOpts = resolvedUserProperties.getOrDefault( SPARK_PRPTY_DRV_EXTRA_JOPTS, "" ).trim();
    String userExecutorOpts = resolvedUserProperties.getOrDefault( SPARK_PRPTY_EXEC_EXTRA_JOPTS, "" ).trim();

    systemSparkProperties.put( SPARK_PRPTY_DRV_EXTRA_JOPTS, driverExtraJavaOptions( userDriverOpts ) );
    systemSparkProperties.put( SPARK_PRPTY_EXEC_EXTRA_JOPTS, executorExtraJavaOptions( userExecutorOpts ) );
    systemSparkProperties.put( SPARK_PRPTY_JARS, jars.stream().collect( Collectors.joining( COMMA ) ) );

    return systemSparkProperties;
  }

  /**
   * Given a map of properties, returns all the properties that start with "spark."
   *
   * @param propMap - properties map to search
   * @return map of all properties that start with "spark."
   */
  private Map<String, String> getSparkPropertiesFromMap( Map<String, Object> propMap ) {
    Map<String, String> sparkPropertiesMap = new ConcurrentHashMap<>();

    if ( propMap == null || propMap.isEmpty() ) {
      return sparkPropertiesMap;
    }

    for ( Map.Entry<String, Object> propEntry : propMap.entrySet() ) {
      if ( propEntry.getKey().startsWith( SPARK_PROP_PREFIX ) ) {
        sparkPropertiesMap.put( propEntry.getKey(), propEntry.getValue().toString() );
      }
    }

    return sparkPropertiesMap;
  }

  /**
   * Maintains a map of Spark Application settings with values and which mechanism
   * defined the value. This map is utilized for logging purposes.
   *
   * @param requestId
   * @param allConfigs
   * @param label
   */
  private void populateConfigSetterMap( String requestId, Map<String, String> allConfigs, String label ) {
    Map<String, ConfigSetter> configSetterMap = allConfigs.entrySet()
      .stream()
      .collect( Collectors.toMap(
        Map.Entry::getKey, e -> new ConfigSetter( e.getValue(), label )
      ) );

    RequestData requestData = sessionTracker.getRequestData( requestId );
    if ( null != requestData ) {
      requestData.getConfigSetterMap().putAll( configSetterMap );
    }
  }

  /**
   * Removes all blacklisted spark properties from properties map.  And returns a new map with all the blacklisted props
   * that were removed.
   *
   * @param sparkProperties - map of all spark properties
   * @return map of all removed blacklisted spark props
   */
  private Map<String, String> removeBlacklistedSparkProperties( Map<String, String> sparkProperties ) {
    Map<String, String> blacklistedSparkProps = new ConcurrentHashMap<>();

    if ( sparkProperties == null || sparkProperties.isEmpty() ) {
      return blacklistedSparkProps;
    }

    for ( Map.Entry<String, String> propEntry : sparkProperties.entrySet() ) {
      if ( SparkPropertyBlacklistEnum.isSparkPropertyBlacklisted( propEntry.getKey() ) ) {
        sparkProperties.remove( propEntry.getKey() );
        blacklistedSparkProps.put( propEntry.getKey(), propEntry.getValue() );
      }
    }

    return blacklistedSparkProps;
  }

  /**
   * Convenience POGO
   */
  public class ConfigSetter {
    private String value;
    private String setter;

    public ConfigSetter( String value, String setter ) {
      this.value = value;
      this.setter = setter;
    }

    public String getValue() {
      return value;
    }

    public String getSetter() {
      return setter;
    }
  }
}
