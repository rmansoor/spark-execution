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

package com.pentaho.di.engine.spark.daemon.session.events;

import com.pentaho.di.engine.spark.daemon.config.MessageLoader;
import com.pentaho.di.engine.spark.daemon.session.RequestData;
import com.pentaho.di.engine.spark.daemon.spark.util.PathUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * This class is responsible for removing a configuration directory (containing spark-defaults.conf) after a request is
 * removed from the SessionTracker
 *
 * @author jjarvis
 */

@Component
public class RemoveConfDirSessionTrackerEvent extends BaseSessionTrackerEvent {

  private static final MessageLoader MESSAGE_LOADER = new MessageLoader( RemoveConfDirSessionTrackerEvent.class );

  private static final Logger LOG = LoggerFactory.getLogger( RemoveConfDirSessionTrackerEvent.class );

  @Override
  public void afterRemoveRequest( String requestId, RequestData requestData ) {
    if ( requestData != null ) {
      Path confDir = requestData.getConfDir();
      if ( confDir != null && Files.exists( confDir ) ) {
        try {
          LOG.info( MESSAGE_LOADER.get( "RemoveConfDirSessionTrackerEvent.CleaningTempConfDir", confDir.toString() ) );
          PathUtils.deleteDirectory( confDir );
        } catch ( IOException e ) {
          LOG.warn( MESSAGE_LOADER.get( "RemoveConfDirSessionTrackerEvent.ErrorCleaningConfDir", confDir.toString() ),
            e );
        }
      }
    }

  }

}
