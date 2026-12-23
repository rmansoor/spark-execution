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
import org.pentaho.di.core.database.DatabaseInterface;
import org.pentaho.di.core.exception.KettleDatabaseException;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.steps.tableoutput.TableOutputMeta;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

public class ImpalaTableOutputActionImpl extends HiveTableOutputActionImpl {
  private static final String IMPALA_DRIVER = "com.cloudera.impala.jdbc41.Driver";

  private DatabaseInterface databaseMeta;
  private TableOutputMeta tableOutputMeta;
  private TransMeta transMeta;

  public ImpalaTableOutputActionImpl( TableOutputMeta tableOutputMeta, TransMeta transMeta ) {
    super();
    this.databaseMeta = tableOutputMeta.getDatabaseMeta().getDatabaseInterface();
    this.tableOutputMeta = tableOutputMeta;
    this.transMeta = transMeta;
  }

  static String createJdbcUrl( TransMeta transMeta, DatabaseInterface databaseMeta )
    throws KettleDatabaseException {
    String hostname = transMeta.environmentSubstitute( databaseMeta.getHostname() );
    String port = transMeta.environmentSubstitute( databaseMeta.getDatabasePortNumberString() );
    String database = transMeta.environmentSubstitute( databaseMeta.getDatabaseName() );
    return databaseMeta.getURL( hostname, port, database );
  }

  static String createImpalaJdbcUrl( String jdbcUrl, Properties props ) {
    String impalaParamString = "";

    Set<String> impalaKeys = props.stringPropertyNames()
      .stream()
      .filter( s -> s.contains( "EXTRA_OPTION_IMPALA" ) )
      .collect( Collectors.toSet() );

    //assume that any parameters would be for kerberos options
    if ( !impalaKeys.isEmpty() ) {
      Map<String, String> impalaParams = new HashMap<>();

      impalaKeys.stream().forEach( s ->
        impalaParams.put( s.split( "[.]" )[ 1 ], props.getProperty( s ) ) );

      //convert to url string of params
      impalaParamString = impalaParams.entrySet().stream().map(
        entry -> entry.getKey() + "=" + entry.getValue()
      ).collect( Collectors.joining( ";" ) );
    }

    return jdbcUrl + ";" + impalaParamString;
  }

  @Override
  public void insertIntoTable( String tableName, Dataset<Row> rowDataset ) throws KettleDatabaseException {
    String jdbcUrl = createJdbcUrl( transMeta, databaseMeta );
    Properties properties = createProperties( transMeta, databaseMeta );
    jdbcUrl = createImpalaJdbcUrl( jdbcUrl, databaseMeta.getAttributes() );

    properties.setProperty( "driver", IMPALA_DRIVER );

    rowDataset.write().mode( SaveMode.Append ).jdbc( jdbcUrl, tableName, properties );
  }

  private Properties createProperties( TransMeta transMeta, DatabaseInterface databaseMeta ) {
    Properties properties = new Properties();
    properties.put( "driver", databaseMeta.getDriverClass() );
    properties.put( "user", transMeta.environmentSubstitute( databaseMeta.getUsername() ) );
    properties.put( "password", transMeta.environmentSubstitute( databaseMeta.getPassword() ) );
    return properties;
  }

  @Override
  public String constructColumnName( String tableName, String columnName ) {
    return columnName;
  }
}
