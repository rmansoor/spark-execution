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

package com.crosswalkdata.di.trans.steps.lakehouse;

import org.pentaho.di.core.Const;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaFactory;

/** One output field of a lakehouse input step: the PDI field, the table column it comes from, and its PDI type. */
public class LakehouseField implements Cloneable {
  private String name;
  private String column;
  private String type = "String";
  private int length = -1;
  private int precision = -1;
  private String format;

  public LakehouseField() {
  }

  public LakehouseField( String name, String column, String type ) {
    this.name = name;
    this.column = column;
    this.type = type;
  }

  public String getName() { return name; }
  public void setName( String name ) { this.name = name; }
  /** @return the table column, or the field name when no column is set */
  public String getColumn() { return Const.isEmpty( column ) ? name : column; }
  public String getColumnSetting() { return column; }
  public void setColumn( String column ) { this.column = column; }
  public String getType() { return type; }
  public void setType( String type ) { this.type = Const.isEmpty( type ) ? "String" : type; }
  public int getLength() { return length; }
  public void setLength( int length ) { this.length = length; }
  public int getPrecision() { return precision; }
  public void setPrecision( int precision ) { this.precision = precision; }
  public String getFormat() { return format; }
  public void setFormat( String format ) { this.format = format; }

  public ValueMetaInterface toValueMeta( String origin ) throws KettlePluginException {
    ValueMetaInterface v = ValueMetaFactory.createValueMeta( name, ValueMetaFactory.getIdForValueMeta( type ),
      length, precision );
    v.setOrigin( origin );
    if ( !Const.isEmpty( format ) ) {
      v.setConversionMask( format );
    }
    return v;
  }

  @Override
  public LakehouseField clone() {
    try {
      return (LakehouseField) super.clone();
    } catch ( CloneNotSupportedException e ) {
      throw new IllegalStateException( e );
    }
  }
}
