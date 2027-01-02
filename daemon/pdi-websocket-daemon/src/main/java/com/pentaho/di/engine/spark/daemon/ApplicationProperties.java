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

package com.pentaho.di.engine.spark.daemon;

import com.pentaho.di.engine.spark.daemon.validation.ApplicationPropertyValidate;
import jakarta.validation.Valid;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;
import org.springframework.validation.annotation.Validated;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Created by ccaspanello on 8/1/17.
 */
@Configuration
@ConfigurationProperties( prefix = "" )
@Component
@Validated
@ApplicationPropertyValidate
public class ApplicationProperties {
  private static final String SPARK_PROPERTIES_PRFX = "spark.";

  @Value( "${info.build.version}" )
  private String infoBuildVersion;

  @Autowired @Valid private Environment environment;

  @Value( "${websocketURL}" )
  private String websocketURL;

  @Value( "${hadoopConfDir}" )
  private String hadoopConfDir;

  @Value( "${sparkHome}" )
  private String sparkHome;

  @Value( "${extraLib:./extra}" )
  private String extraLib;

  @Value( "${additionalJarFolderList:}" )
  private String additionalJarFolderList;

  @Value( "${hadoopUser}" )
  private String hadoopUser;

  /**
   * The unbound activation the daemon hands to Spark drivers and executors (CWDI-271). It can be the activation
   * text or, on Databricks, a secret reference such as {@code {{secrets/scope/key}}}. Never logged.
   */
  @Value( "${licenseActivation:#{null}}" )
  private String licenseActivation;

  /**
   * Where the token a Spark driver must show when it connects back is stored ({@code env:NAME} or {@code file:/path};
   * S2). Unset: no token is required, as before. Never the value itself.
   */
  @Value( "${daemon.driver.token.secretRef:#{null}}" )
  private String driverTokenSecretRef;

  /** The PEM file of the CA a driver trusts for a wss callback (passed to drivers the daemon starts); optional. */
  @Value( "${daemon.driver.ca:#{null}}" )
  private String driverCa;

  @Value( "${sparkApp}" )
  private String sparkApp;

  @Value( "${sparkAppJar}" )
  private String sparkAppJar;

  @Value( "${sparkAppClass}" )
  private String sparkAppClass;

  @Value( "${sparkAppVerbose:true}" )
  private boolean sparkAppVerbose;

  @Value( "${spark.master}" )
  private String sparkMaster;

  @Value( "${spark.submit.deployMode}" )
  private String sparkDeployMode;

  @Value( "${driverDebugPort:#{-1}}" )
  private int driverDebugPort;

  @Value( "${executorDebugPort:#{-1}}" )
  private int executorDebugPort;

  @Value( "${suspendDebug:#{false}}" )
  private boolean suspendDebug;

  @Value( "${spark.driver.memory}" )
  private String sparkDriverMemory;

  @Value( "${spark.executor.memory}" )
  private String sparkExecutorMemory;


  @Value( "${setArchivePdiMetastore:#{null}}" )
  private String archivePdiMetastore;

  @Value( "${setArchivePdiExecutor:#{null}}" )
  private String archivePdiExecutor;

  @Value( "${archiveDirNameMetastore:#{null}}" )
  private String archiveDirNameMetastore;

  /**
   * Jar name prefixes in the PDI {@code lib} folder that must come before Spark's own copy on the driver class path
   * (client mode). PDI 11.1 needs commons-lang3 3.18; Spark 4.0.1 ships 3.17. Empty turns this off.
   */
  @Value( "${classPathFirstJars:commons-lang3-}" )
  private String classPathFirstJars;

  /**
   * The data-integration folder inside the Kubernetes container image (cluster mode). When set, files under
   * {@code sparkApp} in spark.jars and spark.files are passed as {@code local://} paths in the image, so nothing is
   * uploaded at submit time.
   */
  @Value( "${kubernetesImageSparkApp:#{null}}" )
  private String kubernetesImageSparkApp;

  @Value( "${archiveDirNameExecutor:#{null}}" )
  private String archiveDirNameExecutor;

  @Value( "${spark.archives:#{null}}" )
  private String sparkArchives;

  @Value( "${keytabLocation}" )
  private String keytab;

  @Value( "${kerberosPrincipal}" )
  private String kerberosPrincipal;

  @Value( "${disableProxyUser:#{false}}" )
  private boolean disableProxyUser;

  @Value( "${driver.security.keytabLocation:#{null}}" )
  private String driverSecurityKeytabLocation;

  @Value( "${driver.security.principal:#{null}}" )
  private String driverSecurityPrincipal;

  @Value( "${overwriteConfig:#{true}}" )
  private boolean overwriteConfig;

  @Value( "${writeConfigForEachRequest:#{true}}" )
  private boolean writeConfigForEachRequest;

  @Value( "${ael.ssl.enabled:#{false}}" )
  private boolean sslEnabled;

  @Value( "${ael.ssl.port:#{-1}}" )
  private int sslServerPort;

  @Value( "${ael.ssl.key-store:#{null}}" )
  private String sslKeyStorePath;

  @Value( "${ael.ssl.key-store-type:#{null}}" )
  private String keyStoreType;

  @Value( "${ael.ssl.key-store-password:#{null}}" )
  private String keyStorePassword;

  @Value( "${ael.ssl.key-password:#{null}}" )
  private String keyPassword;

  @Value( "${ael.ssl.cert-type:RSA}" )
  private String certType;

  @Value( "${ael.unencrypted.port:#{-1}}" )
  private int httpPort;

  @Value( "${http.security.keytabLocation:#{null}}" )
  private String httpSecurityKeytabLocation;

  @Value( "${http.security.principal:#{null}}" )
  private String httpSecurityPrincipal;

  @Value( "${http.security.debug:#{false}}" )
  private boolean httpSecurityDebug;

  @Value( "${driver.session.timeout:30s}" )
  private String driverSessionTimeout;

  @Value( "${driver.session.maxLiving.timeout:1h}" )
  private String driverSessionMaxLiving;

  @Value( "${driver.session.maxIdle.timeout:15m}" )
  private String driverSessionMaxIdle;

  @Value( "${driver.session.maxRequestThreads:#{0}}" )
  private int maxRequestThreads;

  /**
   * Max text & binary message size (in bytes) for WebSocket endpoint running in the PDI Spark Driver
   */
  @Value( "${driver.websocket.maxMessageBufferSize:#{2097152}}" )
  private int driverWebsocketMaxMessageBufferSize;

  /**
   * Max text & binary message size (in bytes) for WebSocket endpoint running in the PDI AEL Daemon
   */
  @Value( "${daemon.websocket.maxMessageBufferSize:#{2097152}}" )
  private int daemonWebsocketMaxMessageBufferSize;


  @Value( "${stepTuningOverrideForceCoalesceList:#{false}}" )
  private boolean stepTuningOverrideForceCoalesceList;

  /**
   * Post-finish timeout window in seconds for Kubernetes deployments.
   * After spark-submit exits with code 0, the pod status listener keeps the Informer running for this duration
   * to allow executor pods time to transition to the Succeeded phase before setting the app state to FINISHED.
   * Default: 30 seconds
   */
  @Value( "${request.status.kubernetes.finish.window:#{30}}" )
  private long requestStatusKubernetesFinishWindow;

  @Value( "${driver.firstRequest.timeout:5m}" )
  private String driverFirstRequestTimeout;

  @Value( "${driver.session.monitor.time.interval:5s}" )
  private String driverSessionMonitorTimeInterval;


  public int getHttpPort() {
    return httpPort;
  }

  public Environment getEnvironment() {
    return environment;
  }

  public boolean isSslEnabled() {
    return sslEnabled;
  }

  public String getSslKeyStorePath() {
    return sslKeyStorePath;
  }

  public String getKeyStoreType() {
    return keyStoreType;
  }

  public String getKeyStorePassword() {
    return keyStorePassword;
  }

  public String getKeyPassword() {
    return keyPassword;
  }

  public String getCertType() {
    return certType;
  }

  public String getEncFileName() {
    return encFileName;
  }

  @Value( "${ael.ssl.enc-properties:#{\"config/enc-ssl.properties\"}}" )
  private String encFileName;


  public String getInfoBuildVersion() {
    return infoBuildVersion;
  }

  public int getSslServerPort() {
    return sslServerPort;
  }

  public String getWebsocketURL() {
    return websocketURL;
  }

  public String getHadoopConfDir() {
    return hadoopConfDir;
  }

  public String getSparkHome() {
    return sparkHome;
  }

  public String getLicenseActivation() {
    return licenseActivation;
  }

  public String getDriverTokenSecretRef() {
    return driverTokenSecretRef;
  }

  public String getDriverCa() {
    return driverCa;
  }

  public String getHadoopUser() {
    return hadoopUser;
  }

  public String getSparkApp() {
    return sparkApp;
  }

  public String getSparkAppJar() {
    return sparkAppJar;
  }

  public String getSparkAppClass() {
    return sparkAppClass;
  }

  public boolean isSparkAppVerbose() {
    return sparkAppVerbose;
  }

  public String getSparkMaster() {
    return sparkMaster;
  }

  public String getSparkDeployMode() {
    return sparkDeployMode;
  }

  public void setSparkMaster( String sparkMaster ) {
    this.sparkMaster = sparkMaster;
  }

  public void setSparkDeployMode( String sparkDeployMode ) {
    this.sparkDeployMode = sparkDeployMode;
  }

  public String getSparkArchives() {
    return sparkArchives;
  }

  public void setSparkArchives( String sparkArchives ) {
    this.sparkArchives = sparkArchives;
  }

  public int getDriverDebugPort() {
    return driverDebugPort;
  }

  public int getExecutorDebugPort() {
    return executorDebugPort;
  }

  public boolean getSuspendDebug() {
    return suspendDebug;
  }

  public String getSparkDriverMemory() {
    return sparkDriverMemory;
  }

  public String getSparkExecutorMemory() {
    return sparkExecutorMemory;
  }

  public String getArchivePdiMetastore() {
    return archivePdiMetastore;
  }

  public void setArchivePdiMetastore( String archivePdiMetastore ) {
    this.archivePdiMetastore = archivePdiMetastore;
  }

  public String getArchivePdiExecutor() {
    return archivePdiExecutor;
  }

  public void setArchivePdiExecutor( String archivePdiExecutor ) {
    this.archivePdiExecutor = archivePdiExecutor;
  }

  public String getArchiveDirNameMetastore() {
    return archiveDirNameMetastore;
  }

  public void setArchiveDirNameMetastore( String archiveDirNameMetastore ) {
    this.archiveDirNameMetastore = archiveDirNameMetastore;
  }

  public String getClassPathFirstJars() {
    return classPathFirstJars;
  }

  public String getKubernetesImageSparkApp() {
    return kubernetesImageSparkApp;
  }

  public void setKubernetesImageSparkApp( String kubernetesImageSparkApp ) {
    this.kubernetesImageSparkApp = kubernetesImageSparkApp;
  }

  public String getArchiveDirNameExecutor() {
    return archiveDirNameExecutor;
  }

  public void setArchiveDirNameExecutor( String archiveDirNameExecutor ) {
    this.archiveDirNameExecutor = archiveDirNameExecutor;
  }

  public String getKeytab() {
    return keytab;
  }

  public String getKerberosPrincipal() {
    return kerberosPrincipal;
  }

  public boolean isDisableProxyUser() {
    return disableProxyUser;
  }

  public String getDriverSecurityKeytabLocation() {
    return driverSecurityKeytabLocation;
  }

  public String getDriverSecurityPrincipal() {
    return driverSecurityPrincipal;
  }

  public boolean isOverwriteConfig() {
    return overwriteConfig;
  }

  public boolean isWriteConfigForEachRequest() {
    return writeConfigForEachRequest;
  }

  public String getHttpSecurityKeytabLocation() {
    return httpSecurityKeytabLocation;
  }

  public String getHttpSecurityPrincipal() {
    return httpSecurityPrincipal;
  }

  public boolean isHttpSecurityDebug() {
    return httpSecurityDebug;
  }

  public String getDriverSessionTimeout() {
    return driverSessionTimeout;
  }

  public String getDriverSessionMaxLiving() {
    return driverSessionMaxLiving;
  }

  public String getDriverSessionMaxIdle() {
    return driverSessionMaxIdle;
  }

  public int getMaxRequestThreads() {
    return maxRequestThreads;
  }

  public int getDriverWebsocketMaxMessageBufferSize() {
    return driverWebsocketMaxMessageBufferSize;
  }

  public void setDriverWebsocketMaxMessageBufferSize( int driverWebsocketMaxMessageBufferSize ) {
    this.driverWebsocketMaxMessageBufferSize = driverWebsocketMaxMessageBufferSize;
  }

  public int getDaemonWebsocketMaxMessageBufferSize() {
    return daemonWebsocketMaxMessageBufferSize;
  }

  public void setDaemonWebsocketMaxMessageBufferSize( int daemonWebsocketMaxMessageBufferSize ) {
    this.daemonWebsocketMaxMessageBufferSize = daemonWebsocketMaxMessageBufferSize;
  }

  public String getExtraLib() {
    return extraLib;
  }

  public void setExtraLib( String extraLib ) {
    this.extraLib = extraLib;
  }

  public String getAdditionalJarFolderList() {
    return additionalJarFolderList;
  }

  public void setAdditionalJarFolderList( String additionalJarFolderList ) {
    this.additionalJarFolderList = additionalJarFolderList;
  }

  public boolean isStepTuningOverrideForceCoalesceList() {
    return stepTuningOverrideForceCoalesceList;
  }

  /**
   * This map will contain all the properties in the "application.properties" file that are prefixed with "spark."
   * Spring boot will use the method "getSpark()" to populate this list.
   */
  private final Map<String, String> sparkNamespaceMap = new ConcurrentHashMap<>();


  /**
   * Return all properties in the "spark" context as a map (i.e. all properties prefixed with "spark.")
   * <p>
   * Spring Boot uses this method to populate the sparkNamespaceMap map.
   * <p>
   * NOTE:  this method is used internally by Spring Boot only. The public getSparkProperties() method will be exposed
   * to the outside world to get spark properties.
   * <p>
   * The map returned will strip the "spark." prefix.  ex: if user configured "spark.jars.packages" the prop name
   * returned in map will be "jars.packages"
   *
   * @return map of all "spark." properties.  Returns empty map if the user has not specified any properties that start
   * with "spark."
   */
  public Map<String, String> getSpark() {
    return sparkNamespaceMap;
  }

  /**
   * Returns a list of all properties prefixed with "spark.".
   * <p>
   * This method is needed because users can add any number of arbitrary spark properties that are not known at compile
   * time.
   *
   * @return map of all spark properties set in the application.properties file by the user.  Returns empty map if the
   * user has not specified any properties that start with "spark."
   */
  public Map<String, String> userDefinedSparkProperties() {
    Map<String, String> sparkProps = new ConcurrentHashMap<>();

    //map of spark properties that Spring Boot "magically" fills.
    Map<String, String> sparkPropNamespaceMap = this.getSpark();

    if ( sparkPropNamespaceMap == null || sparkPropNamespaceMap.isEmpty() ) {
      return sparkProps;
    }

    for ( Map.Entry<String, String> propEntry : sparkPropNamespaceMap.entrySet() ) {
      // NOTE: since SpringBoot will strip "spark." from prop name, we need to add it back to each prop name.
      sparkProps.put( SPARK_PROPERTIES_PRFX + propEntry.getKey(), propEntry.getValue() );
    }

    return sparkProps;
  }

  public void setWebsocketURL( String websocketURL ) {
    this.websocketURL = websocketURL;
  }

  public void setHadoopUser( String hadoopUser ) {
    this.hadoopUser = hadoopUser;
  }

  public void setSparkHome( String sparkHome ) {
    this.sparkHome = sparkHome;
  }

  public void setSparkAppJar( String sparkAppJar ) {
    this.sparkAppJar = sparkAppJar;
  }

  public void setSparkApp( String sparkApp ) {
    this.sparkApp = sparkApp;
  }

  public void setSparkAppVerbose( boolean sparkAppVerbose ) {
    this.sparkAppVerbose = sparkAppVerbose;
  }

  public void setSparkAppClass( String sparkAppClass ) {
    this.sparkAppClass = sparkAppClass;
  }

  public void setSparkDriverMemory( String sparkDriverMemory ) {
    this.sparkDriverMemory = sparkDriverMemory;
  }

  public void setSparkExecutorMemory( String sparkExecutorMemory ) {
    this.sparkExecutorMemory = sparkExecutorMemory;
  }

  public void setHadoopConfDir( String hadoopConfDir ) {
    this.hadoopConfDir = hadoopConfDir;
  }

  public void setHttpPort( int httpPort ) {
    this.httpPort = httpPort;
  }

  public void setDriverDebugPort( int driverDebugPort ) {
    this.driverDebugPort = driverDebugPort;
  }

  public void setExecutorDebugPort( int executorDebugPort ) {
    this.executorDebugPort = executorDebugPort;
  }

  public void setStepTuningOverrideForceCoalesceList( boolean stepTuningOverrideForceCoalesceList ) {
    this.stepTuningOverrideForceCoalesceList = stepTuningOverrideForceCoalesceList;
  }

  public void setSslEnabled( boolean sslEnabled ) {
    this.sslEnabled = sslEnabled;
  }

  public void setSslServerPort( int sslServerPort ) {
    this.sslServerPort = sslServerPort;
  }

  public void setSslKeyStorePath( String sslKeyStorePath ) {
    this.sslKeyStorePath = sslKeyStorePath;
  }

  public void setKeyStoreType( String keyStoreType ) {
    this.keyStoreType = keyStoreType;
  }

  public void setKeyStorePassword( String keyStorePassword ) {
    this.keyStorePassword = keyStorePassword;
  }

  public void setKeyPassword( String keyPassword ) {
    this.keyPassword = keyPassword;
  }

  public void setCertType( String certType ) {
    this.certType = certType;
  }

  public void setKeytab( String keytab ) {
    this.keytab = keytab;
  }

  public void setKerberosPrincipal( String kerberosPrincipal ) {
    this.kerberosPrincipal = kerberosPrincipal;
  }

  public void setDisableProxyUser( boolean disableProxyUser ) {
    this.disableProxyUser = disableProxyUser;
  }

  public void setDriverSecurityKeytabLocation( String driverSecurityKeytabLocation ) {
    this.driverSecurityKeytabLocation = driverSecurityKeytabLocation;
  }

  public void setDriverSecurityPrincipal( String driverSecurityPrincipal ) {
    this.driverSecurityPrincipal = driverSecurityPrincipal;
  }

  public void setHttpSecurityKeytabLocation( String httpSecurityKeytabLocation ) {
    this.httpSecurityKeytabLocation = httpSecurityKeytabLocation;
  }

  public void setHttpSecurityPrincipal( String httpSecurityPrincipal ) {
    this.httpSecurityPrincipal = httpSecurityPrincipal;
  }

  public void setHttpSecurityDebug( boolean httpSecurityDebug ) {
    this.httpSecurityDebug = httpSecurityDebug;
  }

  public void setOverwriteConfig( boolean overwriteConfig ) {
    this.overwriteConfig = overwriteConfig;
  }

  public void setWriteConfigForEachRequest( boolean writeConfigForEachRequest ) {
    this.writeConfigForEachRequest = writeConfigForEachRequest;
  }

  public void setDriverSessionTimeout( String driverSessionTimeout ) {
    this.driverSessionTimeout = driverSessionTimeout;
  }

  public void setDriverSessionMaxLiving( String driverSessionMaxLiving ) {
    this.driverSessionMaxLiving = driverSessionMaxLiving;
  }

  public void setDriverSessionMaxIdle( String driverSessionMaxIdle ) {
    this.driverSessionMaxIdle = driverSessionMaxIdle;
  }

  public void setMaxRequestThreads( int maxRequestThreads ) {
    this.maxRequestThreads = maxRequestThreads;
  }

  public void setSuspendDebug( boolean suspendDebug ) {
    this.suspendDebug = suspendDebug;
  }

  public void setEncFileName( String encFileName ) {
    this.encFileName = encFileName;
  }

  public long getRequestStatusKubernetesFinishWindow() {
    return requestStatusKubernetesFinishWindow;
  }

  public void setRequestStatusKubernetesFinishWindow( long requestStatusKubernetesFinishWindow ) {
    this.requestStatusKubernetesFinishWindow = requestStatusKubernetesFinishWindow;
  }

  public String getDriverFirstRequestTimeout() {
    return driverFirstRequestTimeout;
  }

  public void setDriverFirstRequestTimeout( String driverFirstRequestTimeout ) {
    this.driverFirstRequestTimeout = driverFirstRequestTimeout;
  }

  public String getDriverSessionMonitorTimeInterval() {
    return driverSessionMonitorTimeInterval;
  }

  public void setDriverSessionMonitorTimeInterval( String driverSessionMonitorTimeInterval ) {
    this.driverSessionMonitorTimeInterval = driverSessionMonitorTimeInterval;
  }
}
