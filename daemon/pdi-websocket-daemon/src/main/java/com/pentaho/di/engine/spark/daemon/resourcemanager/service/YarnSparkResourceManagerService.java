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

package com.pentaho.di.engine.spark.daemon.resourcemanager.service;

import com.pentaho.di.engine.spark.daemon.config.MessageLoader;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.SparkAppInfo;
import com.pentaho.di.engine.spark.daemon.session.RequestData;
import org.apache.hadoop.yarn.api.records.ApplicationId;
import org.apache.hadoop.yarn.client.api.YarnClient;
import org.apache.hadoop.yarn.conf.YarnConfiguration;
import org.apache.hadoop.yarn.exceptions.YarnException;
import org.apache.spark.launcher.SparkAppHandle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * YARN {@link SparkResourceManagerService} implementation.
 * <p>
 * This dedicated class follows the same isolation pattern used by
 * {@link KubernetesSparkResourceManagerService}: by confining all Hadoop YARN imports to this
 * class, the JVM only loads them when this implementation is instantiated — which only happens
 * when {@code sparkMaster=yarn}. At that point, {@code daemon.sh} has already resolved the
 * required Hadoop jars ({@code hadoop-common}, {@code hadoop-yarn-client},
 * {@code hadoop-yarn-api}, {@code hadoop-yarn-common}) from
 * {@code $HADOOP_HOME/share/hadoop/common/} and {@code $HADOOP_HOME/share/hadoop/yarn/} and
 * added them to the daemon classpath. {@code HADOOP_HOME} must be set and point to a valid
 * Hadoop installation; the daemon validates this at startup.
 * Local and standalone deployments never instantiate this class and therefore never require
 * Hadoop jars on their classpath.
 * <p>
 * For cancel, {@code YarnClient.killApplication(appId)} is used rather than
 * {@code SparkAppHandle.kill()}. In YARN cluster deploy mode, {@code spark-submit} exits
 * immediately after submission so the handle is detached and {@code handle.kill()} would be
 * a no-op. Contacting the Resource Manager directly via {@code YarnClient} is reliable in
 * both client and cluster modes.
 *
 * @author Hoth Team
 */
public class YarnSparkResourceManagerService implements SparkResourceManagerService {

  private static final Logger LOG = LoggerFactory.getLogger( YarnSparkResourceManagerService.class );
  private static final MessageLoader MESSAGE_LOADER = new MessageLoader( YarnSparkResourceManagerService.class );

  private static final String MSG_CANCELLING = "YarnSparkResourceManagerService.Cancelling";
  private static final String MSG_KILLED = "YarnSparkResourceManagerService.Killed";
  private static final String MSG_KILLING_VIA_HANDLE = "YarnSparkResourceManagerService.KillingViaHandle";

  /** {@inheritDoc} */
  @Override
  public SparkAppInfo resolveSparkAppInfo( RequestData requestData, SparkAppInfo defaultSparkAppInfo ) {
    return defaultSparkAppInfo;
  }

  /** {@inheritDoc} */
  @Override
  public void postSparkLaunch( RequestData requestData, SparkAppHandle sparkAppHandle, String requestId ) {
    // No additional setup required for YARN.
  }

  /** {@inheritDoc} */
  @Override
  public boolean isListenerAlreadyRegistered( RequestData requestData ) {
    return false;
  }

  /**
   * {@inheritDoc}
   * <p>
   * Kills the YARN application by contacting the Resource Manager directly via
   * {@code YarnClient.killApplication(appId)}. The {@code appId} is the YARN application ID
   * string (e.g. {@code application_1234567890_0001}) resolved from the submitted job.
   * If {@code appId} is {@code null} the job has not yet been accepted by YARN and
   * {@code handle.kill()} is used as a fallback to terminate the {@code spark-submit} process.
   */
  @Override
  public void cancelRequest( String requestId, String appId, SparkAppHandle handle ) throws CancelRequestException {
    if ( appId != null ) {
      LOG.atDebug().log( MESSAGE_LOADER.get( MSG_CANCELLING, requestId, appId ) );
      YarnClient yarnClient = createAndStartYarnClient();
      try {
        yarnClient.killApplication( ApplicationId.fromString( appId ) );
        LOG.atInfo().log( MESSAGE_LOADER.get( MSG_KILLED, appId, requestId ) );
      } catch ( YarnException | IOException e ) {
        throw new CancelRequestException(
          "Failed to kill YARN application '" + appId + "' for request '" + requestId + "'", e );
      } finally {
        yarnClient.stop();
      }
    } else if ( handle != null ) {
      LOG.atDebug().log( MESSAGE_LOADER.get( MSG_KILLING_VIA_HANDLE, requestId ) );
      handle.kill();
    } else {
      throw new CancelRequestException(
        "Cannot cancel YARN request '" + requestId + "': no appId or SparkAppHandle available." );
    }
  }

  /**
   * Creates, initialises, and starts a {@link YarnClient}.
   * Package-private to allow test subclasses to supply a mock client without altering production logic.
   */
  YarnClient createAndStartYarnClient() {
    YarnClient yarnClient = YarnClient.createYarnClient();
    yarnClient.init( new YarnConfiguration() );
    yarnClient.start();
    return yarnClient;
  }
}
