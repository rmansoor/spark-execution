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

import org.pentaho.di.core.Const;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.ui.core.dialog.ErrorDialog;
import org.pentaho.di.ui.core.dialog.PropertiesComboDialog;
import org.pentaho.di.ui.spoon.Spoon;
import org.pentaho.di.ui.spoon.trans.TransGraph;
import org.pentaho.ui.xul.impl.AbstractXulEventHandler;

import java.util.List;
import java.util.Map;

public class SparkTuningStepHandler extends AbstractXulEventHandler {
  public static final String SPARK_TUNING_PROPERTIES = "sparkTuningParameters";

  private static final Class<?> PKG = SparkTuningStepHandler.class;
  private static final String HANDLER_NAME = "sparkTuningStepHandler";

  @Override
  public String getName() {
    return HANDLER_NAME;
  }

  // Catching throwable in this case because the Help Browser may not be available and
  // if not catch here XUL will swallow the exception and produce no error to the user.
  @SuppressWarnings( "squid:S1181" )
  public void openSparkTuning() {
    TransGraph transGraph = Spoon.getInstance().getActiveTransGraph();
    StepMeta stepMeta = transGraph.getCurrentStep();
    String title = BaseMessages.getString( PKG, "TransGraph.Dialog.SparkTuning.Title" )
      + " - " + stepMeta.getName();

    List<String> tuningProperties = SparkTunableProperties.getProperties( stepMeta.getStepID() );

    PropertiesComboDialog dialog = new PropertiesComboDialog(
      transGraph.getParent().getShell(),
      transGraph.getTransMeta(),
      stepMeta.getAttributes( SPARK_TUNING_PROPERTIES ),
      title,
      Const.getDocUrl( BaseMessages.getString( PKG, "SparkTuning.Help.Url" ) ),
      BaseMessages.getString( PKG, "SparkTuning.Help.Title" ),
      BaseMessages.getString( PKG, "SparkTuning.Help.Header" )
    );
    dialog.setComboOptions( tuningProperties );
    try {
      Map<String, String> properties = dialog.open();

      // null means the cancel button was clicked otherwise ok was clicked
      if ( null != properties ) {
        stepMeta.setAttributes( SPARK_TUNING_PROPERTIES, properties );
        stepMeta.setChanged();
        transGraph.getSpoon().setShellText();
      }
    } catch ( Throwable e ) {
      new ErrorDialog(
        Spoon.getInstance().getShell(), BaseMessages.getString( PKG, "SparkTuning.UnexpectedError" ), BaseMessages
        .getString( PKG, "SparkTuning.UnexpectedError" ), e );
    }
  }
}
