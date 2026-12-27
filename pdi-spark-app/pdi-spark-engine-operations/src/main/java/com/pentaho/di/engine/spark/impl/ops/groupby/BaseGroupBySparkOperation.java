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

package com.pentaho.di.engine.spark.impl.ops.groupby;

import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.functions.sql.functions.UDAggregateFunctionFactory;
import com.pentaho.di.engine.spark.impl.ops.groupby.builder.GroupBySparkSqlQueryBuilder;
import com.pentaho.di.engine.spark.impl.ops.groupby.model.GroupByAelMeta;
import com.pentaho.di.engine.spark.impl.ops.groupby.model.GroupByAelMetaValidator;
import com.pentaho.di.engine.spark.impl.ops.groupby.model.GroupByAggregationTypeEnum;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.UserDefinedAggregateFunction;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.step.StepMetaInterface;

import java.text.MessageFormat;
import java.util.Optional;

/**
 * Base class for the Native Spark Operation for the PDI "Group By" and "Memory Group By" Steps
 * <p>
 * When run in AEL / Spark, both "Group By" and "Memory Group By" will have the same behavior.
 * <p>
 * The only difference between the 2 implementations is converting from the step-specfic StepMeta classes into the
 * common GroupByAelMeta object.
 * <p>
 * Created by Joe Rice - 2/22/2018
 */
public abstract class BaseGroupBySparkOperation extends BaseSparkOperation {
  private static final long serialVersionUID = 1778585150509557393L;
  private static final Class<?> PKG = BaseGroupBySparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( BaseGroupBySparkOperation.class );

  private static final String TABLE_NAME_GROUP_BY = "groupByStepData";

  // Message keys
  private static final String INITIALIZING_OPERATION = "BaseGroupBySparkOperation.InitializingOperation";
  private static final String GROUPBY_CONFIGURATION = "BaseGroupBySparkOperation.GroupByConfiguration";
  private static final String STEP_NAME = "BaseGroupBySparkOperation.StepName";
  private static final String INPUT_ROW_META_FIELDS = "BaseGroupBySparkOperation.InputRowMetaFields";
  private static final String OUTPUT_ROW_META_FIELDS = "BaseGroupBySparkOperation.OutputRowMetaFields";
  private static final String INITIALIZATION_COMPLETED = "BaseGroupBySparkOperation.InitializationCompleted";
  private static final String APPLYING_OPERATION = "BaseGroupBySparkOperation.ApplyingOperation";
  private static final String MAPPING_STEP_METADATA = "BaseGroupBySparkOperation.MappingStepMetadata";
  private static final String METADATA_MAPPED = "BaseGroupBySparkOperation.MetadataMapped";
  private static final String GROUPING_FIELDS_COUNT = "BaseGroupBySparkOperation.GroupingFieldsCount";
  private static final String AGGREGATE_FIELDS_COUNT = "BaseGroupBySparkOperation.AggregateFieldsCount";
  private static final String VALIDATING_METADATA = "BaseGroupBySparkOperation.ValidatingMetadata";
  private static final String VALIDATION_COMPLETED = "BaseGroupBySparkOperation.ValidationCompleted";
  private static final String RETRIEVING_INPUT_DATASET = "BaseGroupBySparkOperation.RetrievingInputDataset";
  private static final String INPUT_DATASET_RETRIEVED = "BaseGroupBySparkOperation.InputDatasetRetrieved";
  private static final String CREATING_TEMP_VIEW = "BaseGroupBySparkOperation.CreatingTempView";
  private static final String TEMP_VIEW_CREATED = "BaseGroupBySparkOperation.TempViewCreated";
  private static final String OBTAINING_SPARK_SESSION = "BaseGroupBySparkOperation.ObtainingSparkSession";
  private static final String REGISTERING_UDAFS = "BaseGroupBySparkOperation.RegisteringUDAFs";
  private static final String BUILDING_SQL_QUERY = "BaseGroupBySparkOperation.BuildingSqlQuery";
  private static final String SQL_QUERY_BUILT = "BaseGroupBySparkOperation.SqlQueryBuilt";
  private static final String EXECUTING_SQL_QUERY = "BaseGroupBySparkOperation.ExecutingSqlQuery";
  private static final String SQL_QUERY_EXECUTED = "BaseGroupBySparkOperation.SqlQueryExecuted";
  private static final String SETTING_OUTPUT_DATASET = "BaseGroupBySparkOperation.SettingOutputDataset";
  private static final String OPERATION_COMPLETED = "BaseGroupBySparkOperation.OperationCompleted";
  private static final String REGISTERING_ALL_UDAFS = "BaseGroupBySparkOperation.RegisteringAllUDAFs";
  private static final String FOUND_AGGREGATE_TYPES = "BaseGroupBySparkOperation.FoundAggregateTypes";
  private static final String CREATING_UDAF_INSTANCE = "BaseGroupBySparkOperation.CreatingUDAFInstance";
  private static final String REGISTERING_UDAF = "BaseGroupBySparkOperation.RegisteringUDAF";
  private static final String SUCCESSFULLY_REGISTERED_UDAF = "BaseGroupBySparkOperation.SuccessfullyRegisteredUDAF";
  private static final String SUCCESSFULLY_REGISTERED_COUNT = "BaseGroupBySparkOperation.SuccessfullyRegisteredCount";
  private static final String DATAFRAME_SCHEMA = "BaseGroupBySparkOperation.DataFrameSchema";
  private static final String DATAFRAME_TABLE = "BaseGroupBySparkOperation.DataFrameTable";
  private static final String LOG_SQL_QUERY = "BaseGroupBySparkOperation.LogSqlQuery";
  private static final String INCOMING_ROWS = "BaseGroupBySparkOperation.IncomingRows";
  private static final String OUTGOING_ROWS = "BaseGroupBySparkOperation.OutgoingRows";
  private static final String EXECUTING_SQL_QUERY_FOR_STEP = "BaseGroupBySparkOperation.ExecutingSqlQueryForStep";

  protected final transient StepMetaInterface stepMetaInterface;
  protected final transient JavaSparkContext sparkContext;
  protected final transient RowMetaInterface inRowMeta;
  protected final transient RowMetaInterface outRowMeta;

  @SuppressWarnings( "unused" )
  protected BaseGroupBySparkOperation( Operation operation,
                                       Transformation transformation,
                                       StepMeta stepMeta,
                                       JavaSparkContext sparkContext,
                                       ExecutionContext executionContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    stepMetaInterface = stepMeta.getStepMetaInterface();
    inRowMeta = MetaHelper.getPrevStepFields( stepMeta.getParentTransMeta(), operation.getId() );
    outRowMeta = MetaHelper.getRowMeta( stepMeta.getParentTransMeta(), operation.getId() );
    this.sparkContext = sparkContext;

    LOG.logRowlevel( BaseMessages.getString( PKG, GROUPBY_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, STEP_NAME, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_ROW_META_FIELDS, inRowMeta != null ? inRowMeta.size() : 0 ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OUTPUT_ROW_META_FIELDS, outRowMeta != null ? outRowMeta.size() : 0 ) );

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  /**
   * Entry point - applies the GroupBy Operation to the execution plan
   * <p>
   * Gets the input, perform Group By aggregation operations on the data according to what is configured in the Step
   * Meta, then sets resulting rows as the output.
   *
   * @param subscriber the subscriber providing the input and outputs
   */
  @Override public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_OPERATION, getId() ) );

    // Build the GroupBy Ael model from the incoming metadata
    LOG.logRowlevel( BaseMessages.getString( PKG, MAPPING_STEP_METADATA ) );
    GroupByAelMeta groupByAelMeta = this.mapToGroupByAelMeta( inRowMeta, outRowMeta );
    LOG.logDebug( BaseMessages.getString( PKG, METADATA_MAPPED, groupByAelMeta.getStepName() ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, GROUPING_FIELDS_COUNT,
      groupByAelMeta.getGroupingFields() != null ? groupByAelMeta.getGroupingFields().size() : 0 ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, AGGREGATE_FIELDS_COUNT,
      groupByAelMeta.getAggregateFields() != null ? groupByAelMeta.getAggregateFields().size() : 0 ) );

    // Run basic validation on the incoming Group By data
    LOG.logRowlevel( BaseMessages.getString( PKG, VALIDATING_METADATA ) );
    GroupByAelMetaValidator
      .init( groupByAelMeta )
      .validate();
    LOG.logRowlevel( BaseMessages.getString( PKG, VALIDATION_COMPLETED ) );

    // Get the input data
    LOG.logRowlevel( BaseMessages.getString( PKG, RETRIEVING_INPUT_DATASET ) );
    Dataset<Row> input = subscriber.getDatasetInput().orElseGet( this::emptyDataset );
    LOG.logDebug( BaseMessages.getString( PKG, INPUT_DATASET_RETRIEVED ) );

    // Register a Temp Table for the DataFrame so we can run Spark SQL Queries against it.
    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_TEMP_VIEW, TABLE_NAME_GROUP_BY ) );
    input.createOrReplaceTempView( TABLE_NAME_GROUP_BY );
    LOG.logRowlevel( BaseMessages.getString( PKG, TEMP_VIEW_CREATED ) );

    this.logDataFrame( input, BaseMessages.getString( PKG, INCOMING_ROWS ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, OBTAINING_SPARK_SESSION ) );
    SparkSession spark = Util.getSparkSession();

    // We use several custom Spark SQL User Defined Aggregate Functions (UDAFs) in the Group By SQL Queries.  Register
    // each custom Sql Function Name with its implementing class
    LOG.logDebug( BaseMessages.getString( PKG, REGISTERING_UDAFS ) );
    this.registerAllCustomUDAggregateFunctions( spark );

    // Build the Spark SQL query string based on the Group By step configuration found in the AEL metadata
    LOG.logRowlevel( BaseMessages.getString( PKG, BUILDING_SQL_QUERY ) );
    String sqlQuery = GroupBySparkSqlQueryBuilder
      .init( groupByAelMeta, TABLE_NAME_GROUP_BY )
      .buildGroupBySparkSqlQuery();
    LOG.logDebug( BaseMessages.getString( PKG, SQL_QUERY_BUILT ) );

    this.logSqlQuery( sqlQuery, BaseMessages.getString( PKG, EXECUTING_SQL_QUERY_FOR_STEP, groupByAelMeta.getStepName() ) );

    // run Spark SQL SQL Query against our input data DataFrame
    LOG.logDebug( BaseMessages.getString( PKG, EXECUTING_SQL_QUERY ) );
    Dataset<Row> groupByDataFrame = spark.sql( sqlQuery );
    LOG.logDebug( BaseMessages.getString( PKG, SQL_QUERY_EXECUTED ) );

    this.logDataFrame( groupByDataFrame, BaseMessages.getString( PKG, OUTGOING_ROWS ) );

    // Finally, set the output
    LOG.logRowlevel( BaseMessages.getString( PKG, SETTING_OUTPUT_DATASET ) );
    subscriber.setDatasetOutput( groupByDataFrame );
    LOG.logDebug( BaseMessages.getString( PKG, OPERATION_COMPLETED, getId() ) );
  }


  /**
   * This method will find all Aggregation Types that have been configured with a custom Pentaho User Defined Aggregate
   * Function (UDAF) class.
   * <p>
   * For each aggregate type that has custom Function class, it will create a new Function instance and register it with
   * the spark session.
   * <p>
   * NOTE:  Custom UDAF classes are configured in the GroupByAggregationTypeEnum.
   *
   * @param spark - the spark session to register UDAFs to
   */
  protected void registerAllCustomUDAggregateFunctions( SparkSession spark ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, REGISTERING_ALL_UDAFS ) );

    int udafCount = GroupByAggregationTypeEnum.getAllAggregateTypesWithCustomUdaFunction().size();
    LOG.logRowlevel( BaseMessages.getString( PKG, FOUND_AGGREGATE_TYPES, udafCount ) );

    GroupByAggregationTypeEnum
      .getAllAggregateTypesWithCustomUdaFunction()
      .forEach( aggregateType -> {
        LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_UDAF_INSTANCE, aggregateType.name() ) );

        UserDefinedAggregateFunction udaf = UDAggregateFunctionFactory
          .newInstance( aggregateType.getSqlAggFunctionUserDefinedClass() );

        String functionName = aggregateType.getSqlAggFunctionName();
        String className = udaf.getClass().getName();
        LOG.logRowlevel( BaseMessages.getString( PKG, REGISTERING_UDAF, functionName, className ) );

        spark.udf().register( functionName, udaf );
        LOG.logRowlevel( BaseMessages.getString( PKG, SUCCESSFULLY_REGISTERED_UDAF, functionName ) );
      } );

    LOG.logDebug( BaseMessages.getString( PKG, SUCCESSFULLY_REGISTERED_COUNT, udafCount ) );
  }

  /**
   * Row-level logging only. {@code show()} runs a Spark job over everything upstream: on every run it made the group
   * by compute its output once more than needed (for a file input, a full read), only to print a table to stdout.
   */
  protected void logDataFrame( Dataset<org.apache.spark.sql.Row> dataFrame, String message ) {
    if ( !LOG.isRowLevel() ) {
      return;
    }
    LOG.logRowlevel( BaseMessages.getString( PKG, DATAFRAME_SCHEMA, message ) );
    dataFrame.printSchema();
    LOG.logRowlevel( BaseMessages.getString( PKG, DATAFRAME_TABLE, message ) );
    dataFrame.show();
  }

  protected void logSqlQuery( String sqlQuery, String message ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, LOG_SQL_QUERY, message, sqlQuery ) );
  }

  /**
   * Abstract method that subclasses must implement.  Each subclass (GroupBy and MemoryGroupBy) will have different Meta
   * objects.  But they will all map to the same GroupByAelMeta objects.
   *
   * @param inRowMeta  - Meta for incoming rows
   * @param outRowMeta - Meta for outgoing rows
   * @return
   */
  protected abstract GroupByAelMeta mapToGroupByAelMeta( RowMetaInterface inRowMeta,
                                                         RowMetaInterface outRowMeta );
}
