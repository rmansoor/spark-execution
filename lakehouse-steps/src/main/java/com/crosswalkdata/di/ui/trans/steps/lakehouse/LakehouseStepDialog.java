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

import com.crosswalkdata.di.trans.steps.lakehouse.LakehouseStepMeta;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CCombo;
import org.eclipse.swt.custom.CTabFolder;
import org.eclipse.swt.custom.CTabItem;
import org.eclipse.swt.events.ModifyListener;
import org.eclipse.swt.events.ShellAdapter;
import org.eclipse.swt.events.ShellEvent;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Text;
import org.pentaho.di.core.Const;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.BaseStepMeta;
import org.pentaho.di.trans.step.StepDialogInterface;
import org.pentaho.di.ui.core.PropsUI;
import org.pentaho.di.ui.core.widget.TextVar;
import org.pentaho.di.ui.trans.step.BaseStepDialog;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Dialog base of the lakehouse steps: the step name, OK and Cancel, a tab folder, and text, choice and checkbox rows
 * that are bound to the step's settings by tag. Subclasses add their tabs in {@link #addTabs(CTabFolder)}.
 */
public abstract class LakehouseStepDialog extends BaseStepDialog implements StepDialogInterface {

  protected static final Class<?> PKG = LakehouseStepMeta.class;
  protected final LakehouseStepMeta meta;
  protected ModifyListener lsMod;
  /** setting tag -> widget (TextVar, CCombo or checkbox Button) */
  private final Map<String, Control> widgets = new LinkedHashMap<>();

  protected LakehouseStepDialog( Shell parent, Object in, TransMeta transMeta, String stepname ) {
    super( parent, (BaseStepMeta) in, transMeta, stepname );
    meta = (LakehouseStepMeta) in;
  }

  protected static String msg( String key ) {
    return BaseMessages.getString( PKG, key );
  }

  /** @return the message key of the dialog title */
  protected abstract String titleKey();

  /** Adds the step's tabs to the folder. */
  protected abstract void addTabs( CTabFolder tabs );

  /** Shows the step's non-setting data (for example a field list). */
  protected void populateExtra() {
  }

  /** Copies the step's non-setting data from the widgets to {@code target}. */
  protected void getExtra( LakehouseStepMeta target ) {
  }

  @Override
  public String open() {
    Shell parent = getParent();
    Display display = parent.getDisplay();
    shell = new Shell( parent, SWT.DIALOG_TRIM | SWT.RESIZE | SWT.MIN | SWT.MAX );
    props.setLook( shell );
    setShellImage( shell, meta );
    lsMod = e -> meta.setChanged();
    changed = meta.hasChanged();
    FormLayout layout = new FormLayout();
    layout.marginWidth = Const.FORM_MARGIN;
    layout.marginHeight = Const.FORM_MARGIN;
    shell.setLayout( layout );
    shell.setText( msg( titleKey() ) );
    int margin = Const.MARGIN;

    Rows top = new Rows( shell );
    wStepname = top.row( BaseMessages.getString( PKG, "System.Label.StepName" ),
      new Text( shell, SWT.SINGLE | SWT.LEFT | SWT.BORDER ) );
    wStepname.setText( stepname );
    wStepname.addModifyListener( lsMod );

    wOK = new Button( shell, SWT.PUSH );
    wOK.setText( BaseMessages.getString( PKG, "System.Button.OK" ) );
    wCancel = new Button( shell, SWT.PUSH );
    wCancel.setText( BaseMessages.getString( PKG, "System.Button.Cancel" ) );
    setButtonPositions( new Button[] { wOK, wCancel }, margin, null );

    CTabFolder tabs = new CTabFolder( shell, SWT.BORDER );
    props.setLook( tabs, PropsUI.WIDGET_STYLE_TAB );
    FormData fdTabs = new FormData();
    fdTabs.left = new FormAttachment( 0, 0 );
    fdTabs.right = new FormAttachment( 100, 0 );
    fdTabs.top = new FormAttachment( wStepname, margin * 2 );
    fdTabs.bottom = new FormAttachment( wOK, -margin * 2 );
    tabs.setLayoutData( fdTabs );
    addTabs( tabs );
    tabs.setSelection( 0 );

    wOK.addListener( SWT.Selection, e -> ok() );
    wCancel.addListener( SWT.Selection, e -> cancel() );
    shell.addShellListener( new ShellAdapter() {
      @Override
      public void shellClosed( ShellEvent e ) {
        cancel();
      }
    } );
    populate();
    setSize();
    meta.setChanged( changed );
    shell.open();
    while ( !shell.isDisposed() ) {
      if ( !display.readAndDispatch() ) {
        display.sleep();
      }
    }
    return stepname;
  }

  // ---- building blocks ----

  protected Composite tab( CTabFolder folder, String key ) {
    CTabItem item = new CTabItem( folder, SWT.NONE );
    item.setText( msg( key ) );
    Composite comp = new Composite( folder, SWT.NONE );
    props.setLook( comp );
    FormLayout fl = new FormLayout();
    fl.marginWidth = Const.FORM_MARGIN;
    fl.marginHeight = Const.FORM_MARGIN;
    comp.setLayout( fl );
    item.setControl( comp );
    return comp;
  }

  /** A text row with variable support, bound to {@code tag}; the tooltip key is the label key with "Tooltip". */
  protected TextVar text( Rows rows, String tag, String labelKey ) {
    TextVar t = rows.row( msg( labelKey + ".Label" ), new TextVar( transMeta, rows.parent,
      SWT.SINGLE | SWT.LEFT | SWT.BORDER ) );
    t.setToolTipText( msg( labelKey + ".Tooltip" ) );
    t.addModifyListener( lsMod );
    widgets.put( tag, t );
    return t;
  }

  protected CCombo choice( Rows rows, String tag, String labelKey, String[] items ) {
    CCombo c = rows.row( msg( labelKey + ".Label" ), new CCombo( rows.parent, SWT.BORDER | SWT.READ_ONLY ) );
    c.setItems( items );
    c.setToolTipText( msg( labelKey + ".Tooltip" ) );
    c.addModifyListener( lsMod );
    widgets.put( tag, c );
    return c;
  }

  protected Button check( Rows rows, String tag, String labelKey ) {
    Button b = rows.row( msg( labelKey + ".Label" ), new Button( rows.parent, SWT.CHECK ) );
    b.setToolTipText( msg( labelKey + ".Tooltip" ) );
    b.addListener( SWT.Selection, e -> meta.setChanged() );
    widgets.put( tag, b );
    return b;
  }

  // ---- data ----

  private void populate() {
    wStepname.selectAll();
    widgets.forEach( ( tag, c ) -> {
      String v = Const.NVL( meta.get( tag ), "" );
      if ( c instanceof CCombo ) {
        ( (CCombo) c ).setText( v );
      } else if ( c instanceof Button ) {
        ( (Button) c ).setSelection( "Y".equalsIgnoreCase( v ) );
      } else {
        ( (TextVar) c ).setText( v );
      }
    } );
    populateExtra();
  }

  protected void getInfo( LakehouseStepMeta target ) {
    widgets.forEach( ( tag, c ) -> {
      if ( c instanceof CCombo ) {
        target.set( tag, ( (CCombo) c ).getText() );
      } else if ( c instanceof Button ) {
        target.set( tag, ( (Button) c ).getSelection() ? "Y" : "N" );
      } else {
        target.set( tag, ( (TextVar) c ).getText() );
      }
    } );
    getExtra( target );
  }

  private void ok() {
    if ( Const.isEmpty( wStepname.getText() ) ) {
      return;
    }
    stepname = wStepname.getText();
    getInfo( meta );
    meta.setChanged();
    dispose();
  }

  private void cancel() {
    stepname = null;
    meta.setChanged( changed );
    dispose();
  }

  /** Lays out label and control rows from top to bottom, labels on the left of the middle line. */
  protected final class Rows {
    final Composite parent;
    private Control last;

    Rows( Composite parent ) {
      this.parent = parent;
    }

    public <T extends Control> T row( String label, T control ) {
      int margin = Const.MARGIN;
      int middle = props.getMiddlePct();
      Label wl = new Label( parent, SWT.RIGHT );
      wl.setText( label );
      props.setLook( wl );
      FormData fdl = new FormData();
      fdl.left = new FormAttachment( 0, 0 );
      fdl.right = new FormAttachment( middle, -margin );
      fdl.top = last == null ? new FormAttachment( 0, margin + 3 ) : new FormAttachment( last, margin + 3 );
      wl.setLayoutData( fdl );
      props.setLook( control );
      FormData fd = new FormData();
      fd.left = new FormAttachment( middle, 0 );
      fd.right = new FormAttachment( 100, 0 );
      fd.top = last == null ? new FormAttachment( 0, margin ) : new FormAttachment( last, margin );
      control.setLayoutData( fd );
      last = control;
      return control;
    }
  }

  protected Rows rows( Composite parent ) {
    return new Rows( parent );
  }
}
