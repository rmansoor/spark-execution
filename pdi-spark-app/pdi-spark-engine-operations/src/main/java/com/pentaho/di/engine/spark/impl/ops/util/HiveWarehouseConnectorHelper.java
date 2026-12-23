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
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DecimalType;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.List;

/**
 * Purpose: To manage Hortonwork's Hive Warehouse Connector HWC using reflection so as not to include
 * "/usr/hdp/current/hive_warehouse_connector/hive-warehouse-connector-assembly-1.0.0.3.1.0.0-78.jar" in the AEL
 * project. This jar is only available on HDP 3.x platforms and must be linked or copied in the "extra" directory of
 * AEL. The jar enables AEL to read and write from Hive tables under Ranger authorization management.
 * <p>
 * Note the Limitations of this API: https://docs.hortonworks.com/HDPDocuments/HDP3/HDP-3.1
 * .0/integrating-hive/content/hive_configure_a_spark_hive_connection.html
 * <p>
 * Design Decision : Do to caching issues with singleton pattern and lost reflection exception it was abandoned in favor
 * object model.
 */
public class HiveWarehouseConnectorHelper {
  // Note the other connection types DATAFRAME_TO_STREAM and STREAM_TO_STREAM are located here:
  // https://github.com/hortonworks-spark/spark-llap/blob/26d164e62b45cfa1420d5d43cdef13d1d29bb877/src/main/java/com
  // /hortonworks/hwc/HiveWarehouseSession.java#L24
  private static final String HIVE_WAREHOUSE_CONNECTOR = "com.hortonworks.spark.sql.hive.llap.HiveWarehouseConnector";


  // Classes and Methods of HWC API
  private Method sessionMethod;
  private Method builderMethod;
  private Method setDatabaseMethod;
  private Method describeTableMethod;
  private Method executeQueryMethod;
  private Method executeUpdateMethod;

  /**
   * Purpose: Get HortonWork's HiveWarehouseConnector API: https://github
   * .com/hortonworks-spark/spark-llap/blob/master/src/main/java/com/hortonworks/hwc/HiveWarehouseSession.java
   * and https://github.com/hortonworks-spark/spark-llap/blob/master/src/main/java/com/hortonworks/spark/sql/hive
   * /llap/HiveWarehouseSessionImpl.java
   * via reflection
   *
   * @throws ClassNotFoundException - Check to make sure you are running on HDP 3.x or greater and
   *                                hive-warehouse-connector-assembly-xxx.jar in your classpath
   * @throws NoSuchMethodException  - The HWC API has changed and this helper class needs updated.
   */
  public HiveWarehouseConnectorHelper()
    throws ClassNotFoundException, NoSuchMethodException {
    Class hiveWarehouseSessionCls =
      this.getClass().getClassLoader().loadClass( "com.hortonworks.hwc.HiveWarehouseSession" );
    Class hiveWarehouseBuilderCls =
      this.getClass().getClassLoader().loadClass( "com.hortonworks.spark.sql.hive.llap.HiveWarehouseBuilder" );
    Class hiveWarehouseImplCls =
      this.getClass().getClassLoader().loadClass( "com.hortonworks.spark.sql.hive.llap.HiveWarehouseSessionImpl" );
    sessionMethod =
      hiveWarehouseSessionCls.getMethod( "session", SparkSession.class );
    builderMethod =
      hiveWarehouseBuilderCls.getMethod( "build", null );
    setDatabaseMethod =
      hiveWarehouseImplCls.getMethod( "setDatabase", String.class );
    executeQueryMethod =
      hiveWarehouseImplCls.getMethod( "executeQuery", String.class );
    executeUpdateMethod =
      hiveWarehouseImplCls.getMethod( "executeUpdate", String.class );
    describeTableMethod =
      hiveWarehouseImplCls.getMethod( "describeTable", String.class );
  }

  /**
   * Purpose: To create HiveWarehouseSessionImpl object. HiveWarehouseImpl object provides the API for writing and
   * reading from * Hive tables.
   *
   * @return Object of type https://github.com/hortonworks-spark/spark-llap/blob/master/src/main/java/com/hortonworks
   * /spark/sql/hive/llap/HiveWarehouseSessionImpl.java
   * @throws InvocationTargetException - The HWC API has changed and this helper class needs updated.
   * @throws IllegalAccessException    - The HWC API has changed and this helper class needs updated.
   */
  private Object createHiveWarehouseSessionImpl() throws InvocationTargetException, IllegalAccessException {
    Object hiveSession = sessionMethod.invoke( null, SparkSession.builder().getOrCreate() );
    return builderMethod.invoke( hiveSession, null );
  }

  /**
   * Purpose: To execute a Hive select statement against a managed and unmanged Hive tables. Limitations: Supports TEXT
   * and ORC formats but not AVRO or PARQUET
   *
   * @param databaseName - Name of the Hive database to use.
   * @param sqlStmt      - The Hive sql select statement to run.
   * @return - Result dataset of Spark Rows.
   * @throws InvocationTargetException - The HWC API has changed and this helper class needs updated.
   * @throws IllegalAccessException    - The HWC API has changed and this helper class needs updated.
   */
  public Dataset<Row> exectuteQueryStatement( String databaseName, String sqlStmt )
    throws InvocationTargetException, IllegalAccessException {
    Object hiveImpl = createHiveWarehouseSessionImpl();
    setDatabaseMethod.invoke( hiveImpl, databaseName );
    return (Dataset<Row>) executeQueryMethod.invoke( hiveImpl, sqlStmt );
  }

  /**
   * Purpose: To execute Hive update statements such as CREATE, UPDATE, DELETE, INSERT, and MERGE
   *
   * @param databaseName - Name of the Hive database to use.
   * @param updateStmt   - The Hive update SQL statement.
   * @throws InvocationTargetException - The HWC API has changed and this helper class needs updated.
   * @throws IllegalAccessException    - The HWC API has changed and this helper class needs updated.
   */
  public void exectuteUpdateStatement( String databaseName, String updateStmt )
    throws InvocationTargetException, IllegalAccessException {
    Object hiveImpl = createHiveWarehouseSessionImpl();
    setDatabaseMethod.invoke( hiveImpl, databaseName );
    executeUpdateMethod.invoke( hiveImpl, updateStmt );
  }

  /**
   * Purpose: To write a dataset to Hive Table
   * <p>
   * Limitation: CURRENTLY ONLY SUPPORTS WRITTING TO ORC HIVE TABLES
   *
   * @param tableName   - The fully qualified table name including the name of the database to use.
   * @param saveMode    - Spark Save Mode for specifying how to save the table: Append, Overwrite "truncate", Ignore,
   *                    and ErrorIfExists
   * @param writeFromDs - The dataset to load into the table.
   * @throws InvocationTargetException - The HWC API has changed and this helper class needs updated.
   * @throws IllegalAccessException    - The HWC API has changed and this helper class needs updated.
   */
  public void writeTo( String tableName, SaveMode saveMode, Dataset<Row> writeFromDs )
    throws InvocationTargetException, IllegalAccessException {
    // Establish Session for the write statement
    Object hiveImpl = createHiveWarehouseSessionImpl();

    // If we are truncating the table get the hive table Schema and use it instead of default spark schema
    if ( SaveMode.Overwrite == saveMode ) {
      List<Row> dbSchemaDs = fetchHiveSchema( hiveImpl, tableName ).collectAsList();
      // The way TableOutput works is the number of fields streams coming into the step must
      // match the number of columns a table.
      for ( Row dbSchemaRow : dbSchemaDs ) {
        String colName = dbSchemaRow.getString( 0 );
        DataType dtype = hive2SparkType( dbSchemaRow.getString( 1 ) );
        writeFromDs = writeFromDs.withColumn( colName, writeFromDs.col( colName ).cast( dtype ) );
      } // end for loop mapping HiveTypes to Spark types.
    } // end if truncate table

    writeFromDs.toDF().write().format( HIVE_WAREHOUSE_CONNECTOR )
      .option( "table", tableName )
      .mode( saveMode )
      .save();
  }

  /**
   * Purpose: To get the hive types for the columns on a given table.
   *
   * @param hiveImpl  - Hive Warehouse Connector Session
   * @param tableName - Name of the Hive database and table to use.
   * @return - Dataset of strings reperenting the have types.
   * @throws InvocationTargetException - The HWC API has changed and this helper class needs updated.
   * @throws IllegalAccessException    - The HWC API has changed and this helper class needs updated.
   */
  private Dataset<Row> fetchHiveSchema( Object hiveImpl, String tableName )
    throws InvocationTargetException, IllegalAccessException {
    // We have to do this because the "." between the database name
    // and table causes problems with reflection with "describeTable"
    // method. So the database to use must be set and the table describe.
    // TableOutput will always pass in <database name>.<table name>
    String[] arr = tableName.split( "[.]" );
    setDatabaseMethod.invoke( hiveImpl, arr[ 0 ] );
    return (Dataset<Row>) describeTableMethod.invoke( hiveImpl, arr[ 1 ] );
  }

  /**
   * Purpose: To get the corresponding Spark Type for given hive type
   *
   * @param hiveType - String Representing the Hive type from the describeMethod
   * @return - Spark Type
   */
  private DataType hive2SparkType( String hiveType ) {
    // Default to String type so the user can fix this in beeline.
    DataType dtype = DataTypes.StringType;
    // Convert the Hive type to the under lying Spark Type
    if ( "TinyInt".equalsIgnoreCase( hiveType ) ) {
      dtype = DataTypes.ByteType;
    } else if ( "smallint".equals( hiveType ) ) {
      dtype = DataTypes.ShortType;
    } else if ( "integer".equals( hiveType ) ) {
      dtype = DataTypes.IntegerType;
    } else if ( "bigint".equals( hiveType ) ) {
      dtype = DataTypes.LongType;
    } else if ( "float".equals( hiveType ) ) {
      dtype = DataTypes.FloatType;
    } else if ( "double".equals( hiveType ) ) {
      dtype = DataTypes.DoubleType;
    } else if ( hiveType.startsWith( "decimal" ) ) {
      // supports "decimal(10,5)" and "decimal(15)" for the hiveType
      String[] significantDigits =
        hiveType.substring( hiveType.indexOf( '(' ) + 1, hiveType.indexOf( ')' ) ).split( "[,]" );
      int precision = Integer.parseInt( significantDigits[ 0 ].trim() );
      int scale = 0;
      if ( significantDigits.length > 1 ) {
        scale = Integer.valueOf( significantDigits[ 1 ].trim() );
      }
      dtype = new DecimalType( precision, scale );
    } else if ( "string".equals( hiveType ) ) {
      dtype = DataTypes.StringType;
    } else if ( hiveType.startsWith( "varchar" ) ) {
      // This is know defect of hive whare house connector not supporting varchar with a length do
      // to spark's way of defaulting string lengths.
      dtype = DataTypes.StringType;
    } else if ( hiveType.equals( "boolean" ) ) {
      dtype = DataTypes.BooleanType;
    } else if ( hiveType.equals( "date" ) ) {
      dtype = DataTypes.DateType;
    }
    return dtype;
  }
}
