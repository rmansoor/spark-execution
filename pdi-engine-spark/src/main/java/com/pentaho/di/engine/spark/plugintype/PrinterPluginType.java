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

package com.pentaho.di.engine.spark.plugintype;

import org.apache.commons.vfs2.FileObject;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.exception.KettleFileException;
import org.pentaho.di.core.plugins.PluginFolderInterface;
import org.pentaho.di.core.plugins.PluginTypeInterface;
import org.pentaho.di.i18n.BaseMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A utility class for logging information about plugin types and their associated plugin folders and jar files.
 */
public class PrinterPluginType {
  private static final Class<?> PKG = PrinterPluginType.class;
  private static final Logger LOG = LoggerFactory.getLogger( PrinterPluginType.class );

  // Message keys
  private static final String PLUGIN_TYPE_IS_NULL = "PrinterPluginType.PluginTypeIsNull";
  private static final String LOADED_WITH_NO_PLUGIN_FOLDERS = "PrinterPluginType.LoadedWithNoPluginFolders";
  private static final String LOADED_WITH_PLUGIN_FOLDERS_SIZE = "PrinterPluginType.LoadedWithPluginFoldersSize";
  private static final String PLUGIN_TYPE_HAS_FOLDER = "PrinterPluginType.PluginTypeHasFolder";
  private static final String PLUGIN_TYPE_HAS_FILE = "PrinterPluginType.PluginTypeHasFile";
  private static final String PLUGIN_TYPE_HAS_NULL_FILE = "PrinterPluginType.PluginTypeHasNullFile";
  private static final String WARNING_EXCEPTION_FINDING_JAR_FILES = "PrinterPluginType.WarningExceptionFindingJarFiles";

  /**
   * Logs information about the provided plugin type, including its plugin folders and jar files.
   *
   * @param basePluginType
   * @throws KettleFileException
   */
  public void log( PluginTypeInterface basePluginType ) throws KettleException {
    if ( basePluginType == null ) {
      LOG.atWarn().log( BaseMessages.getString( PKG, PLUGIN_TYPE_IS_NULL ) );
    } else if ( basePluginType.getPluginFolders() == null ) {
      LOG.atWarn().log( BaseMessages.getString( PKG, LOADED_WITH_NO_PLUGIN_FOLDERS, basePluginType ) );
    } else {
      LOG.atInfo().log( BaseMessages.getString( PKG, LOADED_WITH_PLUGIN_FOLDERS_SIZE, basePluginType,
        basePluginType.getPluginFolders().size() ) );
      if ( LOG.isDebugEnabled() ) {
        for ( PluginFolderInterface pluginFolder : basePluginType.getPluginFolders() ) {
          FileObject[] jarFiles;
          try {
            jarFiles = pluginFolder.findJarFiles();
          } catch ( KettleFileException e ) {
            // NOTE: Log the exception and continue processing other plugin folders
            LOG.atWarn().setCause( e ).log( BaseMessages.getString( PKG, WARNING_EXCEPTION_FINDING_JAR_FILES,
              pluginFolder.getFolder() ) );
            jarFiles = new FileObject[ 0 ];
          }
          jarFiles = jarFiles == null ? new FileObject[ 0 ] : jarFiles;
          LOG.atDebug().log( BaseMessages.getString( PKG, PLUGIN_TYPE_HAS_FOLDER,
            basePluginType, pluginFolder.getFolder(), jarFiles.length ) );
          if ( LOG.isTraceEnabled() ) {
            for ( FileObject fileObject : jarFiles ) {
              if ( fileObject != null ) {
                LOG.atTrace().log( BaseMessages.getString( PKG, PLUGIN_TYPE_HAS_FILE,
                  basePluginType, fileObject.getPublicURIString() ) );
              } else {
                LOG.atTrace().log( BaseMessages.getString( PKG, PLUGIN_TYPE_HAS_NULL_FILE,
                  basePluginType, pluginFolder.getFolder() ) );
              }
            }
          }
        }
      }
    }
  }
}
