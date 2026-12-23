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

package com.pentaho.di.engine.spark.api;

import java.io.Serializable;
import java.text.SimpleDateFormat;

/**
 * Represents the attributes of a field. This class is used to provide a consistent way of referring to field attibutes,
 * whether retrieved RowMetaInterface, FormatInputOutputField, AvroFormatInputOutputField, or any other variation.
 */
public class Field implements Serializable {
  private static final boolean DEFAULT_NULLABLE = true;
  private static final Object DEFAULT_IFNULL = "";
  private final String name;
  private final String path;
  private final int type;
  private final boolean nullable;
  private final Object ifNull;
  private final SimpleDateFormat dateFormat;
  private int length;
  private int precision;
  private int columnOrdinal;
  private IObjectConverter objectConverter;


  private Field( String name, String path, int type, boolean nullable, Object ifNull, int length,
                 int precision,
                 SimpleDateFormat dateFormat, int columnOrdinal, IObjectConverter objectConverter ) {
    this.path = path;
    this.type = type;
    this.nullable = nullable;
    this.ifNull = ifNull;
    this.name = name;

    this.length = length;
    this.precision = precision;
    this.dateFormat = dateFormat;
    this.columnOrdinal = columnOrdinal;
    this.objectConverter = objectConverter;
  }

  public static FieldBuilder builder() {
    return new FieldBuilder();
  }

  public int getType() {
    return type;
  }

  public boolean isNullable() {
    return nullable;
  }

  public Object getIfNull() {
    return ifNull;
  }

  public String getName() {
    return name;
  }

  public SimpleDateFormat getDateFormat() {
    return dateFormat;
  }

  public int getLength() {
    return length;
  }

  public int getPrecision() {
    return precision;
  }

  public int getColumnOrdinal() {
    return columnOrdinal;
  }

  public IObjectConverter getObjectConverter() {
    return objectConverter;
  }

  @Override public boolean equals( Object o ) {
    if ( this == o ) {
      return true;
    }
    if ( o == null || getClass() != o.getClass() ) {
      return false;
    }

    Field field = (Field) o;

    if ( type != field.type ) {
      return false;
    }
    if ( nullable != field.nullable ) {
      return false;
    }
    if ( length != field.length ) {
      return false;
    }
    if ( precision != field.precision ) {
      return false;
    }
    if ( name != null ? !name.equals( field.name ) : field.name != null ) {
      return false;
    }
    if ( path != null ? !path.equals( field.path ) : field.path != null ) {
      return false;
    }
    if ( ifNull != null ? !ifNull.equals( field.ifNull ) : field.ifNull != null ) {
      return false;
    }
    return dateFormat != null ? dateFormat.equals( field.dateFormat ) : field.dateFormat == null;
  }

  @Override public int hashCode() {
    int result = name != null ? name.hashCode() : 0;
    result = 31 * result + ( path != null ? path.hashCode() : 0 );
    result = 31 * result + type;
    result = 31 * result + ( nullable ? 1 : 0 );
    result = 31 * result + ( ifNull != null ? ifNull.hashCode() : 0 );
    result = 31 * result + length;
    result = 31 * result + precision;
    result = 31 * result + ( dateFormat != null ? dateFormat.hashCode() : 0 );
    return result;
  }

  public String getPath() {
    if ( path == null ) {
      return name;
    }
    return path;
  }

  public static final class FieldBuilder {
    private String name;
    private int type;
    private boolean nullable = DEFAULT_NULLABLE;
    private Object ifNull = DEFAULT_IFNULL;
    private SimpleDateFormat dateFormat = new SimpleDateFormat();
    private int length;
    private int precision;
    private String path;
    private int columnOrdinal;
    private IObjectConverter objectConverter;

    private FieldBuilder() {
    }

    public static FieldBuilder builder() {
      return new FieldBuilder();
    }

    public FieldBuilder name( String name ) {
      this.name = name;
      return this;
    }

    public FieldBuilder path( String path ) {
      this.path = path;
      return this;
    }

    public FieldBuilder type( int type ) {
      this.type = type;
      return this;
    }

    public FieldBuilder nullable( boolean nullable ) {
      this.nullable = nullable;
      return this;
    }

    public FieldBuilder ifNull( Object ifNull ) {
      this.ifNull = ifNull;
      return this;
    }

    public FieldBuilder dateFormat( SimpleDateFormat dateFormat ) {
      if ( dateFormat != null ) {
        this.dateFormat = dateFormat;
      }
      return this;
    }

    public FieldBuilder precision( int precision ) {
      this.precision = precision;
      return this;
    }

    public FieldBuilder length( int length ) {
      this.length = length;
      return this;
    }

    public FieldBuilder columnOrdinal( int columnOrdinal ) {
      this.columnOrdinal = columnOrdinal;
      return this;
    }

    public FieldBuilder objectConverter( IObjectConverter objectConverter ) {
      this.objectConverter = objectConverter;
      return this;
    }

    public FieldBuilder field( Field field ) {
      this.name = field.name;
      this.path = field.path;
      this.type = field.type;
      this.nullable = field.nullable;
      this.ifNull = field.ifNull;
      this.length = field.length;
      this.precision = field.precision;
      this.dateFormat = field.dateFormat;
      this.columnOrdinal = field.columnOrdinal;
      this.objectConverter = field.objectConverter;
      return this;
    }

    public Field build() {
      return new Field( name, path, type, nullable, ifNull, length, precision, dateFormat, columnOrdinal,
        objectConverter );
    }


  }
}
