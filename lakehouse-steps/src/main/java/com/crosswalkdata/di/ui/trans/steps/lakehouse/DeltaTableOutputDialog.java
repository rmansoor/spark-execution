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

package com.crosswalkdata.di.ui.trans.steps.lakehouse;

import com.crosswalkdata.di.trans.steps.lakehouse.DeltaTableOutputMeta;
import org.eclipse.swt.custom.CTabFolder;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Shell;
import org.pentaho.di.trans.TransMeta;

/** Settings dialog of Delta Table Output. */
public class DeltaTableOutputDialog extends LakehouseStepDialog {

  public DeltaTableOutputDialog( Shell parent, Object in, TransMeta transMeta, String stepname ) {
    super( parent, in, transMeta, stepname );
  }

  @Override
  protected String titleKey() {
    return "DeltaTableOutput.Dialog.Title";
  }

  @Override
  protected void addTabs( CTabFolder tabs ) {
    Composite target = tab( tabs, "Lakehouse.Dialog.Tab.Source" );
    Rows r = rows( target );
    text( r, DeltaTableOutputMeta.TABLE, "Lakehouse.Dialog.Table" );
    text( r, DeltaTableOutputMeta.PATH, "Lakehouse.Dialog.Path" );
    choice( r, DeltaTableOutputMeta.MODE, "DeltaTableOutput.Dialog.Mode",
      DeltaTableOutputMeta.MODES.toArray( new String[ 0 ] ) );
    text( r, DeltaTableOutputMeta.CONDITION, "DeltaTableOutput.Dialog.Condition" );
    check( r, DeltaTableOutputMeta.MERGE_SCHEMA, "DeltaTableOutput.Dialog.MergeSchema" );
    text( r, DeltaTableOutputMeta.PARTITION_COLUMNS, "DeltaTableOutput.Dialog.Partition" );
  }
}
