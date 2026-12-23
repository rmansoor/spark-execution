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

package com.pentaho.di.engine.spark.impl.ops.util;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.pentaho.di.core.exception.KettleDatabaseException;

import java.lang.reflect.InvocationTargetException;


public class TableOutputWarehouseActionImpl implements TableOutputAction {

  private SaveMode saveMode = SaveMode.Append;
  // From https://github.com/hortonworks-spark/spark-llap/blob/master/src/main/java/com/hortonworks/hwc/HiveWarehouseSession.java
  // We will need to look at streaming in the future.

  public TableOutputWarehouseActionImpl() {
    //empty constructor
  }

  @Override
  public void truncateTable( String tableName ) throws KettleDatabaseException {
    // Remove previous records
    saveMode = SaveMode.Overwrite;
  }

  @Override
  public void insertIntoTable( String tableName, Dataset<Row> rowDataset ) throws KettleDatabaseException {
    try {
      HiveWarehouseConnectorHelper hwch = new HiveWarehouseConnectorHelper();
      hwch.writeTo( tableName, saveMode, rowDataset );
    } catch ( InvocationTargetException | NoSuchMethodException | IllegalAccessException | ClassNotFoundException e ) {
      throw new KettleDatabaseException( e );
    }
  }

  @Override
  public String constructColumnName( String tableName, String columnName ) {
    return columnName;
  }

  public SaveMode getSaveMode() {
    return saveMode;
  }
}
