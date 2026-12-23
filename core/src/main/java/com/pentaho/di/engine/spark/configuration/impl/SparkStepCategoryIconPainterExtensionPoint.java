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

import com.pentaho.di.engine.spark.util.SparkStepsCategory;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.extension.ExtensionPoint;
import org.pentaho.di.core.extension.ExtensionPointInterface;
import org.pentaho.di.core.gui.AreaOwner;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.TransPainterExtension;
import org.pentaho.di.trans.step.StepMeta;

@ExtensionPoint(
  id = "SparkStepCategoryIconPainterExtensionPoint",
  extensionPointId = "TransPainterStep",
  description = "Paint an icon over a step in case a spark-aware/force-coalesce step is defined"
)
public class SparkStepCategoryIconPainterExtensionPoint implements ExtensionPointInterface {

  private static final String IMG_BASE_PATH = "images/";
  private static final String FORCE_COALESCE_IMG = "force-coalesce.svg";
  private static final String SPARK_AWARE_IMG = "spark-aware.svg";

  private static final Integer X_OFFSET = 13;
  private static final Integer Y_OFFSET = 8;
  private static final Integer IMG_WIDTH = 16;
  private static final Integer IMG_HEIGHT = 16;


  @Override
  public void callExtensionPoint( LogChannelInterface log, Object object ) throws KettleException {
    if ( !( object instanceof TransPainterExtension ) ) {
      return;
    }
    TransPainterExtension extension = (TransPainterExtension) object;
    TransMeta transMeta = extension.transMeta;
    StepMeta stepMeta = extension.stepMeta;

    boolean isParallelSafe = SparkStepsCategory.isParallelSafe( stepMeta.getStepID() );
    boolean isSparkAware = SparkStepsCategory.isSparkAware( stepMeta.getStepID() );

    String image = "";
    if ( isSparkAware ) {
      image = IMG_BASE_PATH + SPARK_AWARE_IMG;
    } else if ( !isParallelSafe ) {
      image = IMG_BASE_PATH + FORCE_COALESCE_IMG;
    }

    if ( image.isEmpty() ) {
      return;
    }
    // Draws the icon image over the step image in the transformation canvas at given offset location.
    extension.gc
      .drawImage( image, getClass().getClassLoader(),
        extension.x1 - X_OFFSET, extension.y1 - Y_OFFSET + extension.iconsize );

    // Adds an AreaOwner for the icon, enabling custom interaction (e.g., tooltips).
    extension.areaOwners.add(
      new AreaOwner( AreaOwner.AreaType.CUSTOM, extension.x1 - X_OFFSET, extension.y1 - Y_OFFSET + extension.iconsize,
        IMG_WIDTH, IMG_HEIGHT, extension.offset, transMeta, stepMeta ) );
  }
}
