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

package com.pentaho.di.engine.spark.impl.ops;

import com.pentaho.di.engine.spark.annotations.JdbcTunable;
import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.annotations.SparkTuningSetting;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.functions.FileInputConverterFunction;
import com.pentaho.di.engine.spark.impl.ops.util.HiveWarehouseConnectorHelper;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.database.DatabaseInterface;
import org.pentaho.di.core.exception.KettleDatabaseException;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.tableinput.TableInputMeta;

import java.lang.reflect.InvocationTargetException;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

@JdbcTunable
@SparkOperationMapping( stepIds = { "TableInput" } )
public class TableInputSparkOperation extends BaseSparkOperation {
  private static final Class<?> PKG = TableInputSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( TableInputSparkOperation.class );
  // Regular expression for matching ${VariableName} and returning just the VariableName
  private static final Pattern PARAM_PAT = Pattern.compile( "[$][{]([^}]+)[}]", Pattern.MULTILINE );
  private static final String IMPALA_DRIVER = "com.cloudera.impala.jdbc41.Driver";

  // Message keys
  private static final String INITIALIZING_OPERATION = "TableInputSparkOperation.InitializingOperation";
  private static final String OPERATION_UUID = "TableInputSparkOperation.OperationUUID";
  private static final String INITIALIZATION_COMPLETED = "TableInputSparkOperation.InitializationCompleted";
  private static final String CREATING_CONNECTION_PROPERTIES = "TableInputSparkOperation.CreatingConnectionProperties";
  private static final String DATABASE_DRIVER = "TableInputSparkOperation.DatabaseDriver";
  private static final String DATABASE_USER = "TableInputSparkOperation.DatabaseUser";
  private static final String CREATING_JDBC_URL = "TableInputSparkOperation.CreatingJdbcUrl";
  private static final String JDBC_URL_CREATED = "TableInputSparkOperation.JdbcUrlCreated";
  private static final String STARTING_HIVE_TABLE_ACTIONS = "TableInputSparkOperation.StartingHiveTableActions";
  private static final String TARGET_DATABASE = "TableInputSparkOperation.TargetDatabase";
  private static final String CURRENT_DATABASE = "TableInputSparkOperation.CurrentDatabase";
  private static final String SWITCHING_TO_DATABASE = "TableInputSparkOperation.SwitchingToDatabase";
  private static final String DATABASE_SWITCHED_SUCCESSFULLY = "TableInputSparkOperation.DatabaseSwitchedSuccessfully";
  private static final String DATABASE_DOES_NOT_EXIST = "TableInputSparkOperation.DatabaseDoesNotExist";
  private static final String ALREADY_USING_CORRECT_DATABASE = "TableInputSparkOperation.AlreadyUsingCorrectDatabase";
  private static final String EXECUTING_HIVE_SQL = "TableInputSparkOperation.ExecutingHiveSql";
  private static final String HIVE_QUERY_EXECUTED_SUCCESSFULLY = "TableInputSparkOperation.HiveQueryExecutedSuccessfully";
  private static final String STARTING_APPLY = "TableInputSparkOperation.StartingApply";
  private static final String META_RETRIEVED_SUCCESSFULLY = "TableInputSparkOperation.MetaRetrievedSuccessfully";
  private static final String CREATING_STRUCT_TYPE_MAPPER = "TableInputSparkOperation.CreatingStructTypeMapper";
  private static final String STRUCT_TYPE_CREATED = "TableInputSparkOperation.StructTypeCreated";
  private static final String COULD_NOT_CREATE_STRUCT_TYPE = "TableInputSparkOperation.CouldNotCreateStructType";
  private static final String CONNECTION_TYPE = "TableInputSparkOperation.ConnectionType";
  private static final String PROCESSING_AS_HIVE2 = "TableInputSparkOperation.ProcessingAsHive2";
  private static final String PROCESSING_AS_HIVE_WAREHOUSE = "TableInputSparkOperation.ProcessingAsHiveWarehouse";
  private static final String PROCESSING_AS_GENERIC_JDBC = "TableInputSparkOperation.ProcessingAsGenericJdbc";
  private static final String DATASET_RETRIEVED_SUCCESSFULLY = "TableInputSparkOperation.DatasetRetrievedSuccessfully";
  private static final String MAPPING_DATASET_TO_KETTLE = "TableInputSparkOperation.MappingDatasetToKettle";
  private static final String DATASET_MAPPED_SUCCESSFULLY = "TableInputSparkOperation.DatasetMappedSuccessfully";
  private static final String SETTING_DATASET_OUTPUT_WITHOUT_MAPPING = "TableInputSparkOperation.SettingDatasetOutputWithoutMapping";
  private static final String APPLY_COMPLETED_SUCCESSFULLY = "TableInputSparkOperation.ApplyCompletedSuccessfully";
  private static final String NO_SUCH_METHOD_ERROR = "TableInputSparkOperation.NoSuchMethodError";
  private static final String SPARK_VERSION_COMPATIBILITY_ISSUE = "TableInputSparkOperation.SparkVersionCompatibilityIssue";
  private static final String EXCEPTION_IN_APPLY = "TableInputSparkOperation.ExceptionInApply";
  private static final String THROWABLE_ERROR_IN_APPLY = "TableInputSparkOperation.ThrowableErrorInApply";
  private final transient TransMeta transMeta;
  private final transient StepMeta stepMeta;
  private final transient JavaSparkContext javaSparkContext;
  @SparkTuningSetting( key = "read.jdbc.columnName", type = String.class )
  private String jdbcColumnName;
  @SparkTuningSetting( key = "read.jdbc.lowerBound", type = Integer.class )
  private Integer jdbcLowerBound;
  @SparkTuningSetting( key = "read.jdbc.upperBound", type = Integer.class )
  private Integer jdbcUpperBound;
  @SparkTuningSetting( key = "read.jdbc.numPartitions", type = Integer.class )
  private Integer jdbcNumPartitions;

  @SuppressWarnings( "unused" )
  private TableInputSparkOperation(
    Operation operation, Transformation transformation, StepMeta stepMeta, JavaSparkContext sparkContext,
    ExecutionContext executionContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OPERATION_UUID, operation.getId() ) );
    this.transMeta = stepMeta.getParentTransMeta();
    this.stepMeta = stepMeta;
    this.javaSparkContext = sparkContext;
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( TableInputSparkOperation::new, FileInputConverterFunction::new );
  }

  /**
   * Purpose: Get the connection information in property form for Spark jdbc connection.
   *
   * @param databaseMeta - Generated by the connction plugin and contains all the connection information.
   * @return - Properties map containing connection infomation
   */
  public static Properties createProperties( TransMeta transMeta, DatabaseInterface databaseMeta ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_CONNECTION_PROPERTIES, databaseMeta.getName() ) );
    Properties properties = new Properties();
    properties.put( "driver", databaseMeta.getDriverClass() );
    properties.put( "user", transMeta.environmentSubstitute( databaseMeta.getUsername() ) );
    properties.put( "password", transMeta.environmentSubstitute( databaseMeta.getPassword() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, DATABASE_DRIVER, databaseMeta.getDriverClass() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, DATABASE_USER, transMeta.environmentSubstitute( databaseMeta.getUsername() ) ) );
    return properties;
  }

  /**
   * Purpose: Generate the jdbc connect string for spark jdbc connection.
   *
   * @param databaseMeta - Generated by the connction plugin and contains all the connection information.
   * @return jdbc connection string
   * @throws KettleDatabaseException
   */
  public static String createJdbcUrl( TransMeta transMeta, DatabaseInterface databaseMeta )
    throws KettleDatabaseException {
    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_JDBC_URL, databaseMeta.getName() ) );
    String hostname = transMeta.environmentSubstitute( databaseMeta.getHostname() );
    String port = transMeta.environmentSubstitute( databaseMeta.getDatabasePortNumberString() );
    String database = transMeta.environmentSubstitute( databaseMeta.getDatabaseName() );
    LOG.logRowlevel( BaseMessages.getString( PKG, JDBC_URL_CREATED, hostname, port, database ) );
    return databaseMeta.getURL( hostname, port, database );
  }

  /**
   * Purpose adds any security properties to the Impala jdbc string
   *
   * @param jdbcUrl
   * @param props
   * @return
   */
  public static String createImpalaJdbcUrl( String jdbcUrl, Properties props ) {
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

  /**
   * Purpose:  Building the sql string based on the dialog box settings of the Table Input step.
   *
   * @param tableInputMeta -  Dialogbox information from the Table Input Step
   * @return Sql String
   * @throws KettleDatabaseException
   */
  public static String buildSqlString( TableInputMeta tableInputMeta ) {
    String sql = replaceQueryVariables( tableInputMeta );

    // Should the output be limited
    String limit = tableInputMeta.getRowLimit();
    if ( ( limit != null ) && ( Integer.valueOf( limit ) > 0 ) ) {
      sql += " LIMIT " + limit;
    }

    return sql;
  }

  /**
   * Purpose: Building the sql string for Oracle databases
   *
   * @param tableInputMeta
   * @return
   */
  public static String buildOracleSqlString( TableInputMeta tableInputMeta ) {
    String sql = replaceQueryVariables( tableInputMeta );

    // Should the output be limited
    String limit = tableInputMeta.getRowLimit();
    if ( ( limit != null ) && ( Integer.valueOf( limit ) > 0 ) ) {
      sql = "SELECT * FROM ( " + sql + " ) WHERE ROWNUM <= " + limit;
    }

    return "( " + sql + " )";
  }

  /**
   * Purpose: It handles the varable substitution from the Transformation. (${VarableName})
   *
   * @param tableInputMeta
   * @return
   */
  public static String replaceQueryVariables( TableInputMeta tableInputMeta ) {
    String sql = tableInputMeta.getSQL();
    // Should we check for paramters to substitute
    if ( tableInputMeta.isVariableReplacementActive() ) {
      // Get parameters from SQL
      Matcher m = PARAM_PAT.matcher( sql );
      // Get the string for each variable denoted by dollar sign followed by curlly brances
      while ( m.find() ) {
        String key = m.group( 1 );
        String sqlkey = "${" + key + "}";
        String value = tableInputMeta.getParentStepMeta().getParentTransMeta().getVariable( key );
        sql = sql.replace( sqlkey, value );
      }
    }

    return sql;
  }


  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  public Dataset<Row> applyHiveWarehouseActions( TableInputMeta tableInputMeta )
    throws ClassNotFoundException, NoSuchMethodException, InvocationTargetException, IllegalAccessException {
    HiveWarehouseConnectorHelper hwch = new HiveWarehouseConnectorHelper();
    // Execute the query string
    String sqlStmt = buildSqlString( tableInputMeta );
    return hwch.exectuteQueryStatement( tableInputMeta.getDatabaseMeta().getDatabaseName(), sqlStmt );
  }

  /**
   * Purpose: Handle the special properities and order of processing associated with Hive 2 connections.
   *
   * @param tableInputMeta -  Dialogbox information from the Table Input Step
   * @return returns the spark row Dataset as a result
   * @throws Throwable
   */
  @SuppressWarnings( "squid:S00112" )
  public Dataset<Row> applyHiveTableActions( TableInputMeta tableInputMeta ) throws Throwable {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_HIVE_TABLE_ACTIONS ) );

    // Point to the correct database
    String dbName = tableInputMeta.getDatabaseMeta().getDatabaseInterface().getDatabaseName();
    LOG.logRowlevel( BaseMessages.getString( PKG, TARGET_DATABASE, dbName ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, CURRENT_DATABASE, spark().catalog().currentDatabase() ) );

    if ( !dbName.equals( spark().catalog().currentDatabase() ) ) {
      if ( spark().catalog().databaseExists( dbName ) ) {
        LOG.logDebug( BaseMessages.getString( PKG, SWITCHING_TO_DATABASE, dbName ) );
        spark().catalog().setCurrentDatabase( dbName );
        LOG.logDebug( BaseMessages.getString( PKG, DATABASE_SWITCHED_SUCCESSFULLY ) );
      } else {
        LOG.logError( BaseMessages.getString( PKG, DATABASE_DOES_NOT_EXIST, dbName ) );
        throw new Throwable( dbName + " does not exist. Check your Hive in application.properties." );
      }
    } else {
      LOG.logRowlevel( BaseMessages.getString( PKG, ALREADY_USING_CORRECT_DATABASE, dbName ) );
    }

    String sqlStmt = buildSqlString( tableInputMeta );
    LOG.logRowlevel( BaseMessages.getString( PKG, EXECUTING_HIVE_SQL, sqlStmt ) );
    Dataset<Row> result = spark().sql( sqlStmt );
    LOG.logDebug( BaseMessages.getString( PKG, HIVE_QUERY_EXECUTED_SUCCESSFULLY ) );
    return result;
  }

  /**
   * Purpose: Handles the regular rdbms connections
   *
   * @param tableInputMeta -  Dialogbox information from the Table Input Step
   * @return returns the spark row Dataset as a result
   * @throws Throwable
   */
  @SuppressWarnings( "squid:S00112" )
  public Dataset<Row> applyGenericJdbcTableActions( TableInputMeta tableInputMeta ) throws Throwable {

    // Get fields from connection diaglog box
    DatabaseInterface databaseMeta = tableInputMeta.getDatabaseMeta().getDatabaseInterface();

    Properties properties = createProperties( this.transMeta, databaseMeta );
    String jdbcUrl = createJdbcUrl( this.transMeta, databaseMeta );
    // Create subquery for jdbc dbtable variable.

    String query;

    if ( databaseMeta.getPluginId().equalsIgnoreCase( "ORACLE" ) ) {
      query = buildOracleSqlString( tableInputMeta );
    } else {
      query = buildSqlString( tableInputMeta );
      query = "( " + query + " ) AS V" + java.util.UUID.randomUUID().toString().replaceAll( "-", "_" );
    }

    //If Impala connection, load vendor specific driver
    if ( databaseMeta.getPluginId().equalsIgnoreCase( "IMPALASIMBA" ) ) {
      try {
        Class.forName( IMPALA_DRIVER );
      } catch ( Exception ex ) {
        throw new Throwable( ex.getMessage() + " Cloudera Driver not loaded for Impala" );
      }

      //the meta has the connection url pointed at Hive2
      jdbcUrl = createImpalaJdbcUrl( jdbcUrl, databaseMeta.getAttributes() );
      properties.setProperty( "driver", IMPALA_DRIVER );
    }

    if ( useJdbcWithTuning() ) {
      return spark().read()
        .jdbc( jdbcUrl, query, jdbcColumnName, jdbcLowerBound, jdbcUpperBound, jdbcNumPartitions, properties );
    } else {
      return spark().read().jdbc( jdbcUrl, query, properties );
    }

  }

  private boolean useJdbcWithTuning() {
    return jdbcColumnName != null && !jdbcColumnName.isEmpty()
      && jdbcLowerBound != null
      && jdbcUpperBound != null
      && jdbcNumPartitions != null;
  }

  @Override
  @SuppressWarnings( "squid:S00112" )
  public void apply( Subscriber subscriber ) {
    // Get Metadata and jdbc connection information
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_APPLY, getId() ) );
    TableInputMeta tableInputMeta = MetaHelper.getTypedStepMeta( stepMeta, TableInputMeta.class );
    LOG.logRowlevel( BaseMessages.getString( PKG, META_RETRIEVED_SUCCESSFULLY ) );

    StructTypeMapper structTypeMapper;
    StructType structType;
    //If field types are available from the table, serialize
    try {
      LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_STRUCT_TYPE_MAPPER ) );
      structTypeMapper =
        new StructTypeMapper( MetaHelper.getRowMeta( stepMeta.getParentTransMeta(), operation.getId() ) );
      structType = structTypeMapper.schema();
      LOG.logDebug( BaseMessages.getString( PKG, STRUCT_TYPE_CREATED, structType.fields().length ) );
    } catch ( RuntimeException e ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, COULD_NOT_CREATE_STRUCT_TYPE, e.getMessage() ) );
      structTypeMapper = null;
      structType = Encoders.javaSerialization( Row.class ).schema();
    }

    MetricsAccumulator metricsAccumulator = subscriber.getMetricsAccumulator();

    try {
      Dataset<Row> result;
      String connectionType = tableInputMeta.getDatabaseMeta().getPluginId();
      LOG.logDebug( BaseMessages.getString( PKG, CONNECTION_TYPE, connectionType ) );

      // Assume all the other connection types are regular JDBC
      if ( connectionType.equals( "HIVE2" ) ) {
        LOG.logDebug( BaseMessages.getString( PKG, PROCESSING_AS_HIVE2 ) );
        result = applyHiveTableActions( tableInputMeta );
      } else if ( connectionType.equals( "HIVEWAREHOUSE" ) ) {
        LOG.logDebug( BaseMessages.getString( PKG, PROCESSING_AS_HIVE_WAREHOUSE ) );
        // Supports reading of Hive Tables using the HiveWareConnector for HDP 2.6.x or 3.x
        result = applyHiveWarehouseActions( tableInputMeta );
      } else {
        LOG.logDebug( BaseMessages.getString( PKG, PROCESSING_AS_GENERIC_JDBC ) );
        result = applyGenericJdbcTableActions( tableInputMeta );
      }

      LOG.logDebug( BaseMessages.getString( PKG, DATASET_RETRIEVED_SUCCESSFULLY ) );

      // Set output to Kettle compatable types
      if ( structTypeMapper != null ) {
        LOG.logDebug( BaseMessages.getString( PKG, MAPPING_DATASET_TO_KETTLE ) );
        // Currently the FileInput Converter Function works for Oracle, Hive and Impala
        Dataset mappedResult = result.mapPartitions(
          new FileInputConverterFunction( operationUUID, stepMeta, metricsAccumulator )
            .asRegisteredFunction( tableInputMeta.getParentStepMeta().getStepID() )
            .toMapPartitionsFunction(),
          Encoders.row( structType ) );
        subscriber.setDatasetOutput( mappedResult );
        LOG.logDebug( BaseMessages.getString( PKG, DATASET_MAPPED_SUCCESSFULLY ) );
      } else {
        LOG.logDebug( BaseMessages.getString( PKG, SETTING_DATASET_OUTPUT_WITHOUT_MAPPING ) );
        subscriber.setDatasetOutput( result );
      }
      LOG.logDebug( BaseMessages.getString( PKG, APPLY_COMPLETED_SUCCESSFULLY, getId() ) );
    } catch ( NoSuchMethodError nsmErr ) {
      LOG.logError( BaseMessages.getString( PKG, NO_SUCH_METHOD_ERROR, nsmErr.getMessage() ), nsmErr );
      LOG.logError( BaseMessages.getString( PKG, SPARK_VERSION_COMPATIBILITY_ISSUE ) );
      subscriber.setDatasetOutput( spark().emptyDataset( Encoders.row( structType ) ) );
      OperationErrorEvent
        .sendEvent( javaSparkContext, getUUID(), "Make sure you are using Spark 2.1 or greater.", nsmErr );
    } catch ( Exception ex ) {
      LOG.logError( BaseMessages.getString( PKG, EXCEPTION_IN_APPLY, ex.getMessage() ), ex );
      subscriber.setDatasetOutput( spark().emptyDataset( Encoders.row( structType ) ) );
      OperationErrorEvent.sendEvent( javaSparkContext, getUUID(), ex.getMessage(), ex );
    } catch ( Throwable e ) {
      LOG.logError( BaseMessages.getString( PKG, THROWABLE_ERROR_IN_APPLY, e.getMessage() ), e );
      subscriber.setDatasetOutput( spark().emptyDataset( Encoders.row( structType ) ) );
      OperationErrorEvent.sendEvent( javaSparkContext, getUUID(), e );
    }

  }
}
