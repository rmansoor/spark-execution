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

package com.pentaho.di.engine.spark.configuration.impl;

import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.ui.spoon.SpoonLifecycleListener;
import org.pentaho.di.ui.spoon.SpoonPerspective;
import org.pentaho.di.ui.spoon.SpoonPlugin;
import org.pentaho.di.ui.spoon.SpoonPluginCategories;
import org.pentaho.di.ui.spoon.SpoonPluginInterface;
import org.pentaho.ui.xul.XulDomContainer;
import org.pentaho.ui.xul.XulException;

import java.util.Enumeration;
import java.util.ResourceBundle;

@SpoonPlugin( id = "SparkStepPropertiesPlugin", image = "" )
@SpoonPluginCategories( { "trans-graph" } )
public class SparkTuningPopupMenu implements SpoonPluginInterface {
  private static Class<?> PKG = SparkTuningPopupMenu.class;

  private final ResourceBundle resourceBundle;
  private SparkTuningStepHandler handler;

  public SparkTuningPopupMenu() {
    handler = new SparkTuningStepHandler();
    resourceBundle = new ResourceBundle() {
      @Override
      public Enumeration<String> getKeys() {
        return null;
      }

      @Override
      protected Object handleGetObject( String key ) {
        return BaseMessages.getString( PKG, key );
      }
    };
  }

  @Override public void applyToContainer( String category, XulDomContainer container ) throws XulException {
    if ( category.equals( "trans-graph" ) ) {
      container.registerClassLoader( getClass().getClassLoader() );
      container.loadOverlay( "com/pentaho/di/engine/spark/configuration/impl/spark-tuning-menu.xul", resourceBundle );
      container.addEventHandler( this.handler );
    }
  }

  @Override public SpoonLifecycleListener getLifecycleListener() {
    return null;
  }

  @Override public SpoonPerspective getPerspective() {
    return null;
  }
}
