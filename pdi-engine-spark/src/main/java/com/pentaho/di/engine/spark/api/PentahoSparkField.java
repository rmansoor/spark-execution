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

import org.apache.spark.sql.Column;
import org.apache.spark.sql.types.DataType;

/**
 * Model class that holds metadata information about a pentaho field.
 * <p>
 * It combines both Pentaho Metadata and Spark SQL metadata for ech field.
 * <p>
 * Created by Joe Rice - 2/9/2018
 */
public class PentahoSparkField {
  String fieldName;
  Field pentahoField;
  DataType sparkSqlDataType;
  Column sparkSqlColumn;

  public String getFieldName() {
    return fieldName;
  }

  public void setFieldName( String fieldName ) {
    this.fieldName = fieldName;
  }

  public Field getPentahoField() {
    return pentahoField;
  }

  public void setPentahoField( Field pentahoField ) {
    this.pentahoField = pentahoField;
  }

  public DataType getSparkSqlDataType() {
    return sparkSqlDataType;
  }

  public void setSparkSqlDataType( DataType sparkSqlDataType ) {
    this.sparkSqlDataType = sparkSqlDataType;
  }

  public Column getSparkSqlColumn() {
    return sparkSqlColumn;
  }

  public void setSparkSqlColumn( Column sparkSqlColumn ) {
    this.sparkSqlColumn = sparkSqlColumn;
  }

  @Override public boolean equals( Object o ) {
    if ( this == o ) {
      return true;
    }
    if ( o == null || getClass() != o.getClass() ) {
      return false;
    }

    PentahoSparkField that = (PentahoSparkField) o;

    return fieldName.equals( that.fieldName );
  }

  @Override public int hashCode() {
    return fieldName.hashCode();
  }
}
