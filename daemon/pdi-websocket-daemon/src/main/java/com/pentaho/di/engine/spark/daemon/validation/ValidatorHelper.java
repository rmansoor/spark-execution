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

package com.pentaho.di.engine.spark.daemon.validation;

import com.google.common.collect.ImmutableMap;
import com.pentaho.di.engine.spark.daemon.config.MessageLoader;
import jakarta.validation.ConstraintValidatorContext;
import org.apache.commons.lang3.StringUtils;
import org.apache.spark.SparkMasterRegex;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.util.matching.Regex;

import java.io.File;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class ValidatorHelper {
  static final String WS_SSL_SCHEMA = "wss";
  /**
   * -1 is special port accepted by URLs to indicate disabled ports or no port specified
   */
  static final String DISABLE_PORT = "-1";
  /**
   * Integer of {@link #DISABLE_PORT}
   */
  static final int DISABLE_PORT_INT = Integer.parseInt( DISABLE_PORT );
  static final String SSL_ENABLED = "true";
  //Bean testing properties
  static final String BEAN_SSL_ENABLED = "sslEnabled";
  static final String BEAN_SSL_SERVER_PORT = "sslServerPort";
  static final String BEAN_SSL_KEYSTORE_PATH = "sslKeyStorePath";
  static final String BEAN_SSL_KEYSTORE_TYPE = "keyStoreType";
  static final String BEAN_SSL_CERT_TYPE = "certType";
  static final String BEAN_WEBSOCKET_URL = "websocketURL";
  static final String BEAN_UNENCRIPTED_PORT = "httpPort";
  static final String BEAN_SPARK_MASTER = "sparkMaster";
  static final String BEAN_SPARK_DEPLOY_MODE = "sparkDeployMode";
  static final String BEAN_HADOOP_CONF_DIR = "hadoopConfDir";
  static final String BEAN_HADOOP_USER = "hadoopUser";
  static final String BEAN_SPARK_HOME = "sparkHome";
  static final String BEAN_SPARK_APP = "sparkApp";
  static final String BEAN_SPARK_JAR = "sparkAppJar";
  static final String BEAN_SPARK_CLASS = "sparkAppClass";
  static final String BEAN_SPARK_ARCHIVES = "sparkArchives" ;
  static final String BEAN_ARCHIVE_DIR_NAME_METASTORE = "archiveDirNameMetastore";
  static final String BEAN_ARCHIVE_DIR_NAME_EXECUTOR = "archiveDirNameExecutor";
  static final String BEAN_DRIVER_DEBUG_PORT = "driverDebugPort";
  static final String BEAN_EXECUTOR_DEBUG_PORT = "executorDebugPort";
  static final String BEAN_SPARK_DRIVER_MEMORY = "sparkDriverMemory";
  static final String BEAN_SPARK_EXECUTOR_MEMORY = "sparkExecutorMemory";
  static final String BEAN_KEYTABLOCATION = "keytab";
  static final String BEAN_KRB_PRINCIPAL = "kerberosPrincipal";
  static final String BEAN_HTTP_SEC_KEYTAB = "httpSecurityKeytabLocation";
  static final String BEAN_HTTP_SEC_PRINCIPAL = "httpSecurityPrincipal";
  static final String BEAN_DRV_SEC_KEYTAB = "driverSecurityKeytabLocation";
  static final String BEAN_DRV_SEC_PRINCIPAL = "driverSecurityPrincipal";
  static final String BEAN_DRV_SESSION_TIMEOUT = "driverSessionTimeout";
  static final String BEAN_DRV_SESSION_MAXLV_TIMEOUT = "driverSessionMaxLiving";
  static final String BEAN_DRV_SESSION_MAXIDLE_TIMEOUT = "driverSessionMaxIdle";
  static final String BEAN_DRV_FIRST_REQUEST_TIMEOUT = "driverFirstRequestTimeout";
  static final String BEAN_DRV_SESSION_MONITOR_TIME_INTERVAL = "driverSessionMonitorTimeInterval";
  //Properties
  static final String PRPTY_SSL_SERVER_PORT = "sslServerPort";
  static final String PRPTY_SSL_KEYSTORE_PATH = "ael.ssl.key-store";
  static final String PRPTY_SSL_KEYSTORE_TYPE = "ael.ssl.key-store-type";
  static final String PRPTY_SSL_CERT_TYPE = "ael.ssl.cert-type";
  static final String PRPTY_SPARK_MASTER = "sparkMaster";
  static final String PRPTY_SPARK_DEPLOY_MODE = "sparkDeployMode";
  static final String PRPTY_WEBSOCKET_URL = "websocketURL";
  static final String PRPTY_HADOOP_CONF_DIR = "hadoopConfDir";
  static final String PRPTY_HADOOP_USER = "hadoopUser";
  static final String PRPTY_SPARK_HOME = "sparkHome";
  static final String PRPTY_SPARK_JAR = "sparkAppJar";
  static final String PRPTY_SPARK_APP = "sparkApp";
  static final String PRPTY_SPARK_CLASS = "sparkAppClass";
  static final String PRPTY_SPARK_ARCHIVES = "spark.archives";
  static final String PRPTY_ARCHIVE_DIR_NAME_METASTORE = "archiveDirNameMetastore";
  static final String PRPTY_ARCHIVE_DIR_NAME_EXECUTOR = "archiveDirNameExecutor";
  static final String PRPTY_DRIVER_DEBUG_PORT = "driverDebugPort";
  static final String PRPTY_EXECUTOR_DEBUG_PORT = "executorDebugPort";
  static final String PRPTY_SPARK_DRIVER_MEMORY = "spark.driver.memory";
  static final String PRPTY_SPARK_EXECUTOR_MEMORY = "spark.executor.memory";
  static final String PRPTY_UNENCRIPTED_PORT = "ael.unencrypted.port";
  static final String PRPTY_KEYTABLOCATION = "keytabLocation";
  static final String PRPTY_KRB_PRINCIPAL = "kerberosPrincipal";
  static final String PRPTY_HTTP_SEC_KEYTAB = "http.security.keytabLocation";
  static final String PRPTY_HTTP_SEC_PRINCIPAL = "http.security.principal";
  static final String PRPTY_DRV_SEC_KEYTAB = "driver.security.keytabLocation";
  static final String PRPTY_DRV_SEC_PRINCIPAL = "driver.security.principal";
  static final String PRPTY_DRV_SESSION_TIMEOUT = "driver.session.timeout";
  static final String PRPTY_DRV_SESSION_MXLV_TIMEOUT = "driver.session.maxLiving.timeout";
  static final String PRPTY_DRV_SESSION_MXIDL_TIMEOUT = "driver.session.maxIdle.timeout";
  static final String PRPTY_DRV_FIRST_REQUEST_TIMEOUT = "driver.firstRequest.timeout";
  static final String PRPTY_DRV_SESSION_MONITOR_TIME_INTERVAL = "driver.session.monitor.time.interval";
  //Debug Messages
  static final String VLD_START_DBG_MSG = "validator.debug.startmessage";
  static final String VLD_END_DGB_MSG = "validator.debug.endmessage";
  static final String TST_RSLT_DBG_MSG = "validator.debug.testmessage";
  //Error Messages
  static final String UNEXPECTED_ERROR = "validator.error.unexpected";
  private static final Logger LOG = LoggerFactory.getLogger( ValidatorHelper.class );
  private static final MessageLoader MESSAGES_LOADER = new MessageLoader( ValidatorHelper.class );
  private static final String HTTP_SSL_SCHEMA = "https";
  private static final String HTTP_SCHEMA = "http";
  private static final String WS_SCHEMA = "ws";
  private static final int MAX_PORT_NUMBER = 65536;
  private static final String TEST_FAILED = "Failed";
  private static final String TEST_SUCCESS = "Success";
  private static final ImmutableMap<String, ByteUnit> byteSuffixes =
    ImmutableMap.<String, ByteUnit>builder()
      .put( "b", ByteUnit.BYTE )
      .put( "k", ByteUnit.KIB )
      .put( "kb", ByteUnit.KIB )
      .put( "m", ByteUnit.MIB )
      .put( "mb", ByteUnit.MIB )
      .put( "g", ByteUnit.GIB )
      .put( "gb", ByteUnit.GIB )
      .put( "t", ByteUnit.TIB )
      .put( "tb", ByteUnit.TIB )
      .put( "p", ByteUnit.PIB )
      .put( "pb", ByteUnit.PIB )
      .build();
  private static final ImmutableMap<String, TimeUnit> timeSuffixes =
    ImmutableMap.<String, TimeUnit>builder()
      .put( "d", TimeUnit.DAYS )
      .put( "h", TimeUnit.HOURS )
      .put( "m", TimeUnit.MINUTES )
      .put( "s", TimeUnit.SECONDS )
      .put( "ms", TimeUnit.MILLISECONDS )
      .put( "ns", TimeUnit.NANOSECONDS )
      .build();

  /**
   * Spark deploy mode: client
   */
  public static final String DEPLOY_MODE_CLIENT = "client";
  /**
   * Spark deploy mode: cluster
   */
  public static final String DEPLOY_MODE_CLUSTER = "cluster";

  /**
   * Valid possible spark deploy modes
   */
  private static final List<String> VALID_SPARK_DEPLOY_MODES = Arrays.asList(
    DEPLOY_MODE_CLIENT,
    DEPLOY_MODE_CLUSTER
  );

  /**
   * Regex pattern to match valid Spark master URLs that are strictly either "local" or "yarn".
   */
  private static final String PATTERN_LOCAL_OR_YARN = "^local$|^yarn$";
  private static final long TIMEOUT_MS_DEFAULT = 30000;
  private static final String NUMERIC_SUFFIX_PATTERN = "([0-9]+)([a-z]+)?";
  private static final String NUMERIC_DECIMAL_SUFFIX_PATTERN = "([0-9]+\\.[0-9]+)([a-z]+)?";

  /**
   * Returns {@code true} if the given Spark Deploy Mode string identifies a cluster mode.
   *
   * @param deployMode the configured {@code deployMode} value, may be {@code null}
   * @return {@code true} if {@code deployMode} matches the cluster deploy mode string
   */
  public static boolean isClusterMode( String deployMode ) {
    return DEPLOY_MODE_CLUSTER.equalsIgnoreCase( deployMode );
  }

  private ValidatorHelper() {
    throw new IllegalStateException( "Utility class" );
  }

  private static boolean pathExists( String path ) {
    File file = new File( path );
    return file.exists();
  }

  /**
   * Verifies if the given path exists on the file system.
   * <p>
   * This method validates that a file or directory exists at the specified path.
   * If the path is null or empty, it is considered valid and returns {@code true},
   * as it may represent an optional or unspecified path.
   * <p>
   * If the path is non-null and non-empty but does not exist, a constraint violation
   * is added to the validation context with the provided error message.
   *
   * @param path                       the file or directory path to verify. May be {@code null} or empty.
   * @param errorMessage               the error message to add to the validation context if the path does not exist
   * @param constraintValidatorContext the validation context for adding constraint violations
   * @return {@code true} if the path is null, empty, or exists on the file system;
   * {@code false} if the path is non-empty but does not exist
   */
  static boolean verifyIfPathExists( String path, String errorMessage,
                                     ConstraintValidatorContext constraintValidatorContext ) {
    boolean valid = true;
    if ( path != null && !path.isEmpty() && !pathExists( path ) ) {
      constraintValidatorContext.buildConstraintViolationWithTemplate( errorMessage )
        .addConstraintViolation();
      valid = false;
    }
    return valid;
  }

  static boolean relatedValues( String value1, String value2, String messageValue1Empty,
                                String messageValue2Empty,
                                ConstraintValidatorContext constraintValidatorContext ) {
    boolean valid = true;
    if ( value1 != null && !value1.isEmpty() ) {
      valid = verifyMandatory( value2, messageValue2Empty, constraintValidatorContext );
    } else {
      if ( value2 != null && !value2.isEmpty() ) {
        constraintValidatorContext.buildConstraintViolationWithTemplate( messageValue1Empty )
          .addConstraintViolation();
        valid = false;
      }
    }
    return valid;
  }

  static boolean verifyMandatory( String value, String errorMessage,
                                  ConstraintValidatorContext constraintValidatorContext ) {
    boolean valid = true;
    if ( StringUtils.isBlank( value ) ) {
      constraintValidatorContext.buildConstraintViolationWithTemplate( errorMessage )
        .addConstraintViolation();
      valid = false;
    }
    return valid;
  }

  static boolean verifyPort( String value, String errorMessage,
                             ConstraintValidatorContext constraintValidatorContext ) {
    //RFC 793 - Port range should be between 0 - 65536 (MAX 16 bits number)
    //-1 is used to for disabled ports
    boolean valid = true;
    if ( value != null && !value.isEmpty() ) {
      // Check for the special disabled port case (-1) or use isValidPort for standard validation
      boolean isDisabledPort = DISABLE_PORT.equals( value );
      if ( !isDisabledPort && !isValidPort( value ) ) {
        constraintValidatorContext.buildConstraintViolationWithTemplate( errorMessage )
          .addConstraintViolation();
        valid = false;
      }
    }
    return valid;
  }

  static boolean verifyWebsocketURL( String value, String errorMessage,
                                     ConstraintValidatorContext constraintValidatorContext ) {
    boolean valid = true;
    if ( value != null && !value.isEmpty() && !isValidWebsocketURL( value ) ) {
      constraintValidatorContext.buildConstraintViolationWithTemplate( errorMessage )
        .addConstraintViolation();
      valid = false;
    }
    return valid;
  }

  static boolean verifyMemSize( String value, String errorMessage,
                                ConstraintValidatorContext constraintValidatorContext ) {
    return verifySuffixes( value, errorMessage, byteSuffixes, constraintValidatorContext );
  }

  static boolean verifyTimeUnits( String value, String errorMessage,
                                  ConstraintValidatorContext constraintValidatorContext ) {
    return verifySuffixes( value, errorMessage, timeSuffixes, constraintValidatorContext );
  }

  private static boolean verifySuffixes( String value, String errorMessage, ImmutableMap suffixes,
                                         ConstraintValidatorContext constraintValidatorContext ) {
    if ( value == null || value.isEmpty() ) {
      return true;
    }

    boolean valid = true;
    String lower = value.toLowerCase().trim();
    Matcher m = Pattern.compile( NUMERIC_SUFFIX_PATTERN ).matcher( lower );
    Matcher fractionMatcher = Pattern.compile( NUMERIC_DECIMAL_SUFFIX_PATTERN ).matcher( lower );

    if ( m.matches() ) {
      String suffix = m.group( 2 );

      // Check for invalid suffixes
      if ( suffix != null && !suffixes.containsKey( suffix ) ) {
        valid = false;
      }

      // If suffix is valid use that, otherwise none was provided and use the default passed
    } else if ( fractionMatcher.matches() ) {
      valid = false;
    } else {
      valid = false;
    }

    if ( !valid ) {
      constraintValidatorContext.buildConstraintViolationWithTemplate( errorMessage )
        .addConstraintViolation();
    }
    return valid;
  }

  public static long getTimeAsMs( String value ) {
    String lower = value.toLowerCase().trim();
    long timeAsMs = TIMEOUT_MS_DEFAULT;

    try {
      Matcher m = Pattern.compile( NUMERIC_SUFFIX_PATTERN ).matcher( lower );

      if ( m.matches() ) {
        long valueL = Long.parseLong( m.group( 1 ) );
        String suffix = m.group( 2 );

        timeAsMs = TimeUnit.MILLISECONDS
          .convert( valueL, suffix != null ? timeSuffixes.get( suffix ) : TimeUnit.MILLISECONDS );
      }
    } catch ( NumberFormatException e ) {
      LOG.error( MESSAGES_LOADER.get( UNEXPECTED_ERROR ), e );
    }
    return timeAsMs;
  }


  public static long getMemAsBytes( String value ) {
    String lower = value.toLowerCase().trim();
    long timeAsMs = TIMEOUT_MS_DEFAULT;

    try {
      Matcher m = Pattern.compile( NUMERIC_SUFFIX_PATTERN ).matcher( lower );

      if ( m.matches() ) {
        long valueL = Long.parseLong( m.group( 1 ) );
        String suffix = m.group( 2 );

        timeAsMs = ByteUnit.BYTE.convertFrom( valueL, suffix != null ? byteSuffixes.get( suffix ) : ByteUnit.GIB );
      }
    } catch ( NumberFormatException e ) {
      LOG.error( MESSAGES_LOADER.get( UNEXPECTED_ERROR ), e );
    }
    return timeAsMs;
  }


  public static boolean isValidWebsocketURL( String urlStr ) {
    boolean isValid = false;
    String auxStr = urlStr != null ? urlStr.toLowerCase() : "";

    if ( auxStr.toLowerCase().contains( WS_SCHEMA ) || auxStr.toLowerCase().contains( WS_SSL_SCHEMA ) ) {
      //let's replace: wss to https and ws to http and validated the URL
      isValid =
        isValidURL( auxStr.replace( WS_SSL_SCHEMA, HTTP_SSL_SCHEMA ).replace( WS_SCHEMA, HTTP_SCHEMA ) );
    }
    return isValid;
  }

  /**
   * Validates whether the given port number is valid.
   * <p>
   * A valid port number is an integer between 0 and {@value #MAX_PORT_NUMBER} (exclusive)
   * as defined by RFC 793 (Transmission Control Protocol).
   * Port -1 is not considered valid by this method.
   *
   * @param port the port number to validate
   * @return {@code true} if the port number is valid; {@code false} otherwise.
   * @since 1.0
   */
  public static boolean isValidPort( int port ) {
    return port >= 0 && port < MAX_PORT_NUMBER;
  }

  /**
   * Validates whether the given port string represents a valid port number.
   * <p>
   * A valid port number is an integer between 0 and {@value #MAX_PORT_NUMBER} (exclusive).
   * Port -1 is not considered valid by this method.
   * <p>
   * If the input string is null or empty, it is considered valid, as it may represent a default or unspecified port.
   *
   * @param portStr the port string to validate. May be {@code null} or empty.
   * @return {@code true} if the port string represents a valid port number; {@code false} otherwise.
   */
  public static boolean isValidPort( String portStr ) {
    if ( portStr == null || portStr.isEmpty() ) {
      return true; //empty ports are valid, they mean the default port
    }

    try {
      int port = Integer.parseInt( portStr );
      return isValidPort( port );
    } catch ( NumberFormatException e ) {
      return false;
    }
  }

  /**
   * Validates whether the given URI string represents a valid URL.
   * <p>
   * This method uses a similar approach to Spring's {@code ResourceUtils.isUrl()} but does not clean
   * the hostname to allow validation of IP addresses with ports (e.g., "192.168.1.1:8080").
   * Additionally, it validates that any port specified in the URL is within the valid range (0 to 65535).
   * This method accepts port -1 as a special case for disabled ports when explicitly specified in URLs.
   * <p>
   * The validation is performed by attempting to create both a {@link URI} and subsequently a
   * {@link java.net.URL} from the input string. If either operation fails, the URI is considered invalid.
   * <p>
   * This method supports all standard URL schemes including but not limited to:
   * <ul>
   *   <li>HTTP and HTTPS protocols</li>
   *   <li>File system URLs</li>
   *   <li>FTP and FTPS protocols</li>
   *   <li>Custom schemes</li>
   * </ul>
   *
   * @param uri the URI string to validate. May be {@code null}.
   * @return {@code true} if the URI string represents a valid URL that can be parsed successfully
   * and has a valid port in the range 0-65535 or -1 for disabled ports (if specified);
   * {@code false} if the URI is {@code null}, empty, malformed, or has an invalid port
   * @throws IllegalArgumentException if the URI contains invalid characters or syntax
   * @see URI#toURL()
   * @see java.net.URL
   * @see org.springframework.util.ResourceUtils#isUrl(String)
   */
  public static boolean isValidURL( String uri ) {
    if ( uri == null ) {
      return false;
    } else {
      try {
        URL url = URI.create( uri ).toURL();
        // -1 is special port accepted by URLs to indicate disabled ports or no port specified
        return url.getPort() == DISABLE_PORT_INT || isValidPort( url.getPort() );
      } catch ( IllegalArgumentException | MalformedURLException ex ) {
        return false;
      }
    }
  }

  /**
   * Validates whether the given Spark deploy mode is valid.
   * <p>
   * A valid Spark deploy mode is one of the following strings:
   * <ul>
   *   <li>"client"</li>
   *   <li>"cluster"</li>
   * </ul>
   * <p>
   * If the input string is null or empty, it is considered invalid.
   *
   * @param deployMode                 the Spark deploy mode string to validate.
   * @param errorMessage               the error message to add to the validation context if the deploy mode is invalid
   * @param constraintValidatorContext the validation context for adding constraint violations
   * @return {@code true} if the deploy mode string represents a valid Spark deploy mode;
   * {@code false} otherwise.
   */
  static boolean verifyDeployMode( String deployMode, String errorMessage,
                                   ConstraintValidatorContext constraintValidatorContext ) {
    boolean valid = true;
    if ( !VALID_SPARK_DEPLOY_MODES.contains( deployMode ) ) {
      constraintValidatorContext.buildConstraintViolationWithTemplate( errorMessage )
        .addConstraintViolation();
      valid = false;
    }
    return valid;
  }



  /**
   * Validates whether the given Spark master URL is valid.
   *
   * @param masterUrl
   * @param errorMessage
   * @param constraintValidatorContext
   * @return
   */
  static boolean verifyMasterUrl( String masterUrl, String errorMessage,
                                  ConstraintValidatorContext constraintValidatorContext ) {
    boolean valid = true;
    List<Regex> sparkMasterRegexes = new ArrayList<>();
    sparkMasterRegexes.add( SparkMasterRegex.LOCAL_N_REGEX() );
    sparkMasterRegexes.add( SparkMasterRegex.LOCAL_CLUSTER_REGEX() );
    sparkMasterRegexes.add( SparkMasterRegex.LOCAL_N_FAILURES_REGEX() );
    sparkMasterRegexes.add( new Regex( PATTERN_LOCAL_OR_YARN, null ) ); // not matching any groups by names
    sparkMasterRegexes.add( SparkMasterRegex.KUBERNETES_REGEX() );

    // spark.master=databricks selects the Databricks launch strategy (DatabricksLaunchConfig), not a Spark master URL
    if ( "databricks".equalsIgnoreCase( masterUrl ) ) {
      return true;
    }
    if ( masterUrl == null || !sparkMasterRegexes.stream()
        .anyMatch( scalaRegex -> scalaRegex.findFirstIn( masterUrl ).isDefined() ) ) {
      constraintValidatorContext.buildConstraintViolationWithTemplate( errorMessage )
        .addConstraintViolation();
      valid = false;
    }
    return valid;
  }
  

  /**
   * Verifies if the given value matches the provided regex pattern.
   * <p>
   * This method validates that the value string matches the given regular expression pattern.
   * If the value is null or does not match the pattern, a constraint violation is added to the
   * validation context with the provided error message.
   *
   * @param value                       the string value to verify. May be {@code null}.
   * @param pattern                     the regex pattern to match against
   * @param errorMessage               the error message to add to the validation context if the value doesn't match
   * @param constraintValidatorContext the validation context for adding constraint violations
   * @return {@code true} if the value matches the pattern; {@code false} otherwise
   */
  static boolean verifyMatchesPattern( String value, Pattern pattern, String errorMessage,
                                       ConstraintValidatorContext constraintValidatorContext ) {
    boolean valid = true;
    if ( value == null || pattern == null || !pattern.matcher( value ).find() ) {
      constraintValidatorContext.buildConstraintViolationWithTemplate( errorMessage )
        .addConstraintViolation();
      valid = false;
    }
    return valid;
  }
  
  static String getTestResult( boolean testResult ) {
    return testResult ? TEST_SUCCESS : TEST_FAILED;
  }
}
