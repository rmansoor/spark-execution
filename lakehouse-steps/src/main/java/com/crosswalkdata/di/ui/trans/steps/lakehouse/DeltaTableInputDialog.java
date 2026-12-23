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

import com.crosswalkdata.di.trans.steps.lakehouse.DeltaTableInputMeta;
import com.crosswalkdata.di.trans.steps.lakehouse.LakehouseField;
import com.crosswalkdata.di.trans.steps.lakehouse.LakehouseStepMeta;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CTabFolder;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.TableItem;
import org.pentaho.di.core.Const;
import org.pentaho.di.core.row.value.ValueMetaFactory;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.ui.core.widget.ColumnInfo;
import org.pentaho.di.ui.core.widget.TableView;

import java.util.ArrayList;
import java.util.List;

/** Settings dialog of Delta Table Input. */
public class DeltaTableInputDialog extends LakehouseStepDialog {

  private TableView wFields;

  public DeltaTableInputDialog( Shell parent, Object in, TransMeta transMeta, String stepname ) {
    super( parent, in, transMeta, stepname );
  }

  @Override
  protected String titleKey() {
    return "DeltaTableInput.Dialog.Title";
  }

  @Override
  protected void addTabs( CTabFolder tabs ) {
    Composite source = tab( tabs, "Lakehouse.Dialog.Tab.Source" );
    Rows r = rows( source );
    text( r, DeltaTableInputMeta.TABLE, "Lakehouse.Dialog.Table" );
    text( r, DeltaTableInputMeta.PATH, "Lakehouse.Dialog.Path" );
    text( r, DeltaTableInputMeta.VERSION, "DeltaTableInput.Dialog.Version" );
    text( r, DeltaTableInputMeta.TIMESTAMP, "DeltaTableInput.Dialog.Timestamp" );
    text( r, DeltaTableInputMeta.FILTER, "DeltaTableInput.Dialog.Filter" );

    Composite fieldsTab = tab( tabs, "Lakehouse.Dialog.Tab.Fields" );
    ColumnInfo[] columns = {
      new ColumnInfo( msg( "Lakehouse.Dialog.Fields.Name" ), ColumnInfo.COLUMN_TYPE_TEXT, false ),
      new ColumnInfo( msg( "Lakehouse.Dialog.Fields.Column" ), ColumnInfo.COLUMN_TYPE_TEXT, false ),
      new ColumnInfo( msg( "Lakehouse.Dialog.Fields.Type" ), ColumnInfo.COLUMN_TYPE_CCOMBO,
        ValueMetaFactory.getValueMetaNames(), true ),
      new ColumnInfo( msg( "Lakehouse.Dialog.Fields.Length" ), ColumnInfo.COLUMN_TYPE_TEXT, false ),
      new ColumnInfo( msg( "Lakehouse.Dialog.Fields.Precision" ), ColumnInfo.COLUMN_TYPE_TEXT, false ),
      new ColumnInfo( msg( "Lakehouse.Dialog.Fields.Format" ), ColumnInfo.COLUMN_TYPE_FORMAT, 3 ) };
    wFields = new TableView( transMeta, fieldsTab, SWT.BORDER | SWT.FULL_SELECTION | SWT.MULTI, columns,
      Math.max( 1, ( (DeltaTableInputMeta) meta ).getFields().size() ), lsMod, props );
    FormData fd = new FormData();
    fd.left = new FormAttachment( 0, 0 );
    fd.right = new FormAttachment( 100, 0 );
    fd.top = new FormAttachment( 0, 0 );
    fd.bottom = new FormAttachment( 100, 0 );
    wFields.setLayoutData( fd );
  }

  @Override
  protected void populateExtra() {
    wFields.removeAll();
    for ( LakehouseField f : ( (DeltaTableInputMeta) meta ).getFields() ) {
      wFields.add( Const.NVL( f.getName(), "" ), Const.NVL( f.getColumnSetting(), "" ), f.getType(),
        f.getLength() < 0 ? "" : Integer.toString( f.getLength() ),
        f.getPrecision() < 0 ? "" : Integer.toString( f.getPrecision() ), Const.NVL( f.getFormat(), "" ) );
    }
    wFields.removeEmptyRows();
    wFields.setRowNums();
    wFields.optWidth( true );
  }

  @Override
  protected void getExtra( LakehouseStepMeta target ) {
    List<LakehouseField> fields = new ArrayList<>();
    for ( int i = 0; i < wFields.nrNonEmpty(); i++ ) {
      TableItem t = wFields.getNonEmpty( i );
      LakehouseField f = new LakehouseField( t.getText( 1 ), t.getText( 2 ), null );
      f.setType( t.getText( 3 ) );
      f.setLength( Const.toInt( t.getText( 4 ), -1 ) );
      f.setPrecision( Const.toInt( t.getText( 5 ), -1 ) );
      f.setFormat( Const.isEmpty( t.getText( 6 ) ) ? null : t.getText( 6 ) );
      fields.add( f );
    }
    ( (DeltaTableInputMeta) target ).setFields( fields );
  }
}
