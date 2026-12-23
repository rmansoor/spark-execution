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
import org.apache.spark.launcher.SparkAppHandle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Default {@link SparkResourceManagerService} implementation for <b>local</b> and
 * <b>Spark standalone</b> resource managers.
 * <p>
 * All methods are pass-through / no-op because {@code SparkAppHandle} already provides
 * accurate application state and lifecycle control for these modes via the
 * {@code spark-submit} process handle.
 *
 * @author Hoth Team
 */
public class DefaultSparkResourceManagerService implements SparkResourceManagerService {

  private static final Logger LOG = LoggerFactory.getLogger( DefaultSparkResourceManagerService.class );
  private static final MessageLoader MESSAGE_LOADER = new MessageLoader( DefaultSparkResourceManagerService.class );

  private static final String MSG_CANCELLING = "DefaultSparkResourceManagerService.Cancelling";

  /** {@inheritDoc} */
  @Override
  public SparkAppInfo resolveSparkAppInfo( RequestData requestData, SparkAppInfo defaultSparkAppInfo ) {
    return defaultSparkAppInfo;
  }

  /** {@inheritDoc} */
  @Override
  public void postSparkLaunch( RequestData requestData, SparkAppHandle sparkAppHandle, String requestId ) {
    // No additional setup required for local / Spark standalone.
  }

  /** {@inheritDoc} */
  @Override
  public boolean isListenerAlreadyRegistered( RequestData requestData ) {
    return false;
  }

  /**
   * {@inheritDoc}
   * <p>
   * Calls {@code handle.kill()} which sends SIGTERM to the {@code spark-submit} child process.
   * {@code appId} is unused — local and standalone deployments do not have a separate
   * resource manager to notify.
   */
  @Override
  public void cancelRequest( String requestId, String appId, SparkAppHandle handle ) throws CancelRequestException {
    if ( handle != null ) {
      LOG.atDebug().log( MESSAGE_LOADER.get( MSG_CANCELLING, requestId ) );
      handle.kill();
    } else {
      throw new CancelRequestException(
        "Cannot cancel request '" + requestId + "': no SparkAppHandle available." );
    }
  }
}

