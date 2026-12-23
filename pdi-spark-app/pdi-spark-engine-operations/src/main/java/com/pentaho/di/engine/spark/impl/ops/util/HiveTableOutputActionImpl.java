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
import org.apache.spark.sql.SparkSession;
import org.pentaho.di.core.exception.KettleDatabaseException;

public class HiveTableOutputActionImpl implements TableOutputAction {
  private static final String INSERT_STATEMENT = "INSERT INTO TABLE %s SELECT * FROM %s";
  private static final String TEMP_VIEW = "TEMP_VIEW";
  private static final String TRUNCATE_STATEMENT = "TRUNCATE TABLE %s";
  private static final String DOT = ".";

  private SparkSession spark;

  public HiveTableOutputActionImpl() {
    this.spark = SparkSession
      .builder()
      .appName( "SparkDriver" )
      .getOrCreate();
  }

  @Override
  public void truncateTable( String tableName ) throws KettleDatabaseException {
    try {
      spark.sql( String.format( TRUNCATE_STATEMENT, tableName ) );
    } catch ( Exception ex ) {
      throw new KettleDatabaseException( "Error truncating table - " + ex );
    }
  }

  @Override
  public void insertIntoTable( String tableName, Dataset<Row> rowDataset ) throws KettleDatabaseException {
    try {
      rowDataset.toDF().createOrReplaceTempView( TEMP_VIEW );

      SparkSession.builder().getOrCreate().sqlContext().sql( String.format( INSERT_STATEMENT, tableName, TEMP_VIEW ) );
    } catch ( Exception ex ) {
      throw new KettleDatabaseException( "Error writing to table - " + ex );
    }
  }

  @Override
  public String constructColumnName( String tableName, String columnName ) {
    return tableName + DOT + columnName;
  }
}
