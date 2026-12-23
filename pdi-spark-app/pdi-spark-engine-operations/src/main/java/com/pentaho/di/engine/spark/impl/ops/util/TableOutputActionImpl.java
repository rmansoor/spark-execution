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
import org.pentaho.di.core.database.Database;
import org.pentaho.di.core.database.DatabaseMeta;
import org.pentaho.di.core.exception.KettleDatabaseException;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.steps.tableoutput.TableOutputMeta;

import java.util.Properties;

public class TableOutputActionImpl implements TableOutputAction {
  public static final String USER_PROPERTY = "user";
  public static final String PWD_PROPERTY = "password";
  public static final String DRIVER_PROPERTY = "driver";

  private TransMeta transMeta;
  private TableOutputMeta outputMeta;
  private Properties connectionProperties;

  public TableOutputActionImpl( TransMeta transMeta, TableOutputMeta outputMeta ) {
    this.transMeta = transMeta;
    this.outputMeta = outputMeta;
    this.connectionProperties = outputMeta.getDatabaseMeta().getConnectionProperties();
  }

  @Override
  public void truncateTable( String tableName ) throws KettleDatabaseException {
    try ( Database database = new Database( outputMeta.getDatabaseMeta() ) ) {
      database.connect();
      database.truncateTable( outputMeta.getSchemaName(), outputMeta.getTableName() );
    }
  }

  @Override
  public void insertIntoTable( String tableName, Dataset<Row> rowDataset ) throws KettleDatabaseException {
    addConnectionProperties( outputMeta.getDatabaseMeta(), connectionProperties );
    rowDataset.write().mode( SaveMode.Append )
      .jdbc( outputMeta.getDatabaseMeta().getURL(), tableName, connectionProperties );
  }

  void addConnectionProperties( DatabaseMeta databaseMeta, Properties properties ) {
    properties.put( USER_PROPERTY, transMeta.environmentSubstitute( databaseMeta.getUsername() ) );
    properties.put( PWD_PROPERTY, transMeta.environmentSubstitute( databaseMeta.getPassword() ) );
    properties.put( DRIVER_PROPERTY, databaseMeta.getDriverClass() );
  }

  @Override
  public String constructColumnName( String tableName, String columnName ) {
    return columnName;
  }
}
