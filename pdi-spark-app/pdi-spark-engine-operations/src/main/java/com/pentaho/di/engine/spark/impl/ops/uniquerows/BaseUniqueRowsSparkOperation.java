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

package com.pentaho.di.engine.spark.impl.ops.uniquerows;

import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.Field;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.ops.uniquerows.builder.UniqueRowsSparkSqlBuilder;
import com.pentaho.di.engine.spark.impl.ops.uniquerows.model.UniqueRowsAelMeta;
import com.pentaho.di.engine.spark.impl.ops.uniquerows.model.UniqueRowsAelMetaValidator;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.step.StepMetaInterface;

import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Base class for the Native Spark Operation for the PDI "Unique Rows" and "Unique Rows By Hashset" Steps
 * <p>
 * When run in AEL / Spark, both "Unique Rows " and "Unique Rows By Hashset" will have the same behavior.
 * <p>
 * The only difference between the 2 implementations is converting from the step-specfic StepMeta classes into the
 * common UniqueRowsAelMeta object.
 * <p>
 * Created by Joe Rice - 2/22/2018
 */
public abstract class BaseUniqueRowsSparkOperation extends BaseSparkOperation {
  private static final long serialVersionUID = 1778585150509557393L;
  private static final LogChannelInterface LOG = new LogChannel( BaseUniqueRowsSparkOperation.class );
  private static final Class<?> PKG = BaseUniqueRowsSparkOperation.class;
  private static final String TABLE_NAME_UNIQUE_ROWS_INPUT = "uniqueRowsInput";

  // Message keys for internationalization
  private static final String MSG_INITIALIZING_OPERATION = "BaseUniqueRowsSparkOperation.InitializingOperation";
  private static final String MSG_INPUT_OUTPUT_FIELDS_COUNT = "BaseUniqueRowsSparkOperation.InputOutputFieldsCount";
  private static final String MSG_INPUT_FIELDS = "BaseUniqueRowsSparkOperation.InputFields";
  private static final String MSG_OUTPUT_FIELDS = "BaseUniqueRowsSparkOperation.OutputFields";
  private static final String MSG_INITIALIZATION_COMPLETED = "BaseUniqueRowsSparkOperation.InitializationCompleted";
  private static final String MSG_APPLYING_OPERATION = "BaseUniqueRowsSparkOperation.ApplyingOperation";
  private static final String MSG_EXPECTED_OUTPUTS = "BaseUniqueRowsSparkOperation.ExpectedOutputs";
  private static final String MSG_BUILDING_AEL_METADATA = "BaseUniqueRowsSparkOperation.BuildingAelMetadata";
  private static final String MSG_UNIQUE_ROWS_CONFIGURATION = "BaseUniqueRowsSparkOperation.UniqueRowsConfiguration";
  private static final String MSG_STEP_NAME = "BaseUniqueRowsSparkOperation.StepName";
  private static final String MSG_REDIRECT_DUPLICATE_ROWS = "BaseUniqueRowsSparkOperation.RedirectDuplicateRows";
  private static final String MSG_COMPARE_FIELDS_COUNT = "BaseUniqueRowsSparkOperation.CompareFieldsCount";
  private static final String MSG_VALIDATING_METADATA = "BaseUniqueRowsSparkOperation.ValidatingMetadata";
  private static final String MSG_VALIDATION_COMPLETED = "BaseUniqueRowsSparkOperation.ValidationCompleted";
  private static final String MSG_DATAFRAME_SCHEMA_INCOMING_ROWS = "BaseUniqueRowsSparkOperation.DataFrameSchemaIncomingRows";
  private static final String MSG_DATAFRAME_SCHEMA_OUTGOING_ROWS = "BaseUniqueRowsSparkOperation.DataFrameSchemaOutgoingRows";
  private static final String MSG_DATAFRAME_SCHEMA_REJECTED_ROWS = "BaseUniqueRowsSparkOperation.DataFrameSchemaRejectedRows";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED = "BaseUniqueRowsSparkOperation.MetricsAccumulatorConfigured";
  private static final String MSG_INITIALIZING_SQL_BUILDER = "BaseUniqueRowsSparkOperation.InitializingSqlBuilder";
  private static final String MSG_SPARK_SESSION_OBTAINED = "BaseUniqueRowsSparkOperation.SparkSessionObtained";
  private static final String MSG_EXECUTING_SQL_UNIQUE_ROWS = "BaseUniqueRowsSparkOperation.ExecutingSqlUniqueRows";
  private static final String MSG_UNIQUE_ROWS_OUTPUT_SET = "BaseUniqueRowsSparkOperation.UniqueRowsOutputSet";
  private static final String MSG_EXECUTING_SQL_DUPLICATE_ROWS = "BaseUniqueRowsSparkOperation.ExecutingSqlDuplicateRows";
  private static final String MSG_DUPLICATE_ROWS_OUTPUT_SET = "BaseUniqueRowsSparkOperation.DuplicateRowsOutputSet";
  private static final String MSG_NO_ERROR_OUTPUT_CONFIGURED = "BaseUniqueRowsSparkOperation.NoErrorOutputConfigured";
  private static final String MSG_OPERATION_COMPLETED = "BaseUniqueRowsSparkOperation.OperationCompleted";
  private static final String MSG_BUILDING_SQL_QUERY_UNIQUE_ROWS = "BaseUniqueRowsSparkOperation.BuildingSqlQueryUniqueRows";
  private static final String MSG_SQL_QUERY_UNIQUE_ROWS = "BaseUniqueRowsSparkOperation.SqlQueryUniqueRows";
  private static final String MSG_EXECUTING_SQL_QUERY_UNIQUE_ROWS = "BaseUniqueRowsSparkOperation.ExecutingSqlQueryUniqueRows";
  private static final String MSG_UNIQUE_ROWS_QUERY_EXECUTED = "BaseUniqueRowsSparkOperation.UniqueRowsQueryExecuted";
  private static final String MSG_BUILDING_SQL_QUERY_DUPLICATE_ROWS = "BaseUniqueRowsSparkOperation.BuildingSqlQueryDuplicateRows";
  private static final String MSG_SQL_QUERY_REJECTED_ROWS = "BaseUniqueRowsSparkOperation.SqlQueryRejectedRows";
  private static final String MSG_EXECUTING_SQL_QUERY_REJECTED_ROWS = "BaseUniqueRowsSparkOperation.ExecutingSqlQueryRejectedRows";
  private static final String MSG_DUPLICATE_ROWS_QUERY_EXECUTED = "BaseUniqueRowsSparkOperation.DuplicateRowsQueryExecuted";
  private static final String MSG_DATAFRAME_SCHEMA = "BaseUniqueRowsSparkOperation.DataFrameSchema";
  private static final String MSG_DATAFRAME_TABLE = "BaseUniqueRowsSparkOperation.DataFrameTable";
  private static final String MSG_SQL_QUERY = "BaseUniqueRowsSparkOperation.SqlQuery";

  protected final StepMetaInterface stepMetaInterface;
  protected final JavaSparkContext sparkContext;
  protected final Operation operation;
  protected final RowMetaInterface inRowMeta;
  protected final RowMetaInterface outRowMeta;
  protected final List<Field> inRowFields;
  protected final List<Field> outRowFields;
  protected MetricsAccumulator metricsAccumulator = MetricsAccumulator.empty();

  @SuppressWarnings( "unused" )
  protected BaseUniqueRowsSparkOperation( Operation operation,
                                          Transformation transformation,
                                          StepMeta stepMeta,
                                          JavaSparkContext sparkContext,
                                          ExecutionContext executionContext ) {
    super( operation );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZING_OPERATION,
                  stepMeta.getName(), operation.getId() ) );

    this.stepMetaInterface = stepMeta.getStepMetaInterface();
    this.inRowMeta = MetaHelper.getPrevStepFields( stepMeta.getParentTransMeta(), operation.getId() );
    this.outRowMeta = MetaHelper.getRowMeta( stepMeta.getParentTransMeta(), operation.getId() );

    this.inRowFields = StructTypeMapper.from( inRowMeta );
    this.outRowFields = StructTypeMapper.from( outRowMeta );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INPUT_OUTPUT_FIELDS_COUNT, inRowFields.size(), outRowFields.size() ) );
    LOG.logDebug( BaseMessages.getString( PKG, MSG_INPUT_FIELDS, inRowFields ) );
    LOG.logDebug( BaseMessages.getString( PKG, MSG_OUTPUT_FIELDS, outRowFields ) );

    this.sparkContext = sparkContext;
    this.operation = operation;

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZATION_COMPLETED, stepMeta.getName() ) );
  }

  /**
   * @return the logical operation.
   */
  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  /**
   * @return the id of the step
   */
  @Override public String getId() {
    return operation.getId();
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
    LOG.logDebug( BaseMessages.getString( PKG, MSG_APPLYING_OPERATION, getId() ) );
    long startTime = System.currentTimeMillis();

    UniqueRowsSparkSqlBuilder sparkSqlBuilder = null;
    Dataset<org.apache.spark.sql.Row> outputUniqueRowsDataFrame = null;
    Dataset<org.apache.spark.sql.Row> outputRejectedRowsDataFrame = null;
    Set<SparkOperation> expectedOutputs = subscriber.getExpectedOutputs();
    Set<SparkOperation> expectedErrorOutputs = subscriber.getExpectedErrorOutputs();

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_EXPECTED_OUTPUTS,
                  expectedOutputs.size(), expectedErrorOutputs.size() ) );

    // Build the Unique Rows Ael model from the incoming metadata
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_BUILDING_AEL_METADATA ) );
    UniqueRowsAelMeta uniqueRowsAelMeta = this.mapToUniqueRowsAelMeta( inRowMeta, outRowMeta );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_UNIQUE_ROWS_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_NAME, uniqueRowsAelMeta.getStepName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_REDIRECT_DUPLICATE_ROWS, uniqueRowsAelMeta.isRedirectDuplicateRow() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_COMPARE_FIELDS_COUNT, uniqueRowsAelMeta.getCompareFields() != null ? uniqueRowsAelMeta.getCompareFields().size() : 0 ) );

    Dataset<Row> inputs = subscriber.getDatasetInput().orElseGet( this::emptyDataset );

    // Run basic validation on the incoming Unique Row data
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_VALIDATING_METADATA ) );
    UniqueRowsAelMetaValidator
      .init( uniqueRowsAelMeta, expectedOutputs, expectedErrorOutputs )
      .validate();
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_VALIDATION_COMPLETED ) );

    this.logDataFrame( inputs, BaseMessages.getString( PKG, MSG_DATAFRAME_SCHEMA_INCOMING_ROWS ) );

    // Get the input data
    metricsAccumulator = subscriber.getMetricsAccumulator();
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED, getId() ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INITIALIZING_SQL_BUILDER ) );
    sparkSqlBuilder = UniqueRowsSparkSqlBuilder
      .init( uniqueRowsAelMeta, TABLE_NAME_UNIQUE_ROWS_INPUT, inRowFields, inputs );

    SparkSession spark = Util.getSparkSession();
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_SPARK_SESSION_OBTAINED ) );

    // execute the SQL that returns only the unique rows
    LOG.logDebug( BaseMessages.getString( PKG, MSG_EXECUTING_SQL_UNIQUE_ROWS ) );
    outputUniqueRowsDataFrame = this.executeSqlGetUniqueRows( spark, uniqueRowsAelMeta, sparkSqlBuilder );

    // Finally, set the output
    subscriber.setDatasetOutput( outputUniqueRowsDataFrame );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_UNIQUE_ROWS_OUTPUT_SET ) );

    // If the user has chosen to redirect duplicate rows to error stream, run the SQL to get the duplicate rows
    // then set error output
    if ( !expectedErrorOutputs.isEmpty() && uniqueRowsAelMeta.isRedirectDuplicateRow() ) {
      LOG.logDebug( BaseMessages.getString( PKG, MSG_EXECUTING_SQL_DUPLICATE_ROWS ) );
      // execute the SQL that returns only the duplicate rows
      outputRejectedRowsDataFrame = this
        .executeSqlGetDuplicateRows( spark, uniqueRowsAelMeta, sparkSqlBuilder );

      // Set the error output
      subscriber.setErrorDatasetOutput( outputRejectedRowsDataFrame );
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_DUPLICATE_ROWS_OUTPUT_SET ) );
    } else {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_NO_ERROR_OUTPUT_CONFIGURED ) );
    }

    long elapsedTime = System.currentTimeMillis() - startTime;
    LOG.logDebug( BaseMessages.getString( PKG, MSG_OPERATION_COMPLETED, getId(), elapsedTime ) );
  }

  protected Dataset<org.apache.spark.sql.Row> executeSqlGetUniqueRows( SparkSession spark,
                                                                       UniqueRowsAelMeta uniqueRowsAelMeta,
                                                                       UniqueRowsSparkSqlBuilder sparkSqlBuilder ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_BUILDING_SQL_QUERY_UNIQUE_ROWS ) );
    Dataset<org.apache.spark.sql.Row> outputUniqueRowsDataFrame = null;
    String sqlQuery = sparkSqlBuilder.buildUniqueRowsSparkSqlQuery( false );

    this.logSqlQuery( sqlQuery, BaseMessages.getString( PKG, MSG_SQL_QUERY_UNIQUE_ROWS, uniqueRowsAelMeta.getStepName() ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_EXECUTING_SQL_QUERY_UNIQUE_ROWS ) );
    long startTime = System.currentTimeMillis();
    outputUniqueRowsDataFrame = spark.sql( sqlQuery );

    // count() runs the query over everything upstream: only when debug logging is on
    if ( LOG.isDebug() ) {
      long uniqueRowCount = outputUniqueRowsDataFrame.count();
      LOG.logDebug( BaseMessages.getString( PKG, MSG_UNIQUE_ROWS_QUERY_EXECUTED, uniqueRowCount, System.currentTimeMillis() - startTime ) );
    }

    this.logDataFrame( outputUniqueRowsDataFrame, BaseMessages.getString( PKG, MSG_DATAFRAME_SCHEMA_OUTGOING_ROWS ) );

    return outputUniqueRowsDataFrame;
  }

  protected Dataset<org.apache.spark.sql.Row> executeSqlGetDuplicateRows( SparkSession spark,
                                                                          UniqueRowsAelMeta uniqueRowsAelMeta,
                                                                          UniqueRowsSparkSqlBuilder sparkSqlBuilder ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_BUILDING_SQL_QUERY_DUPLICATE_ROWS ) );
    Dataset<org.apache.spark.sql.Row> outputDuplicateRowsDataFrame = null;
    String sqlQuery = sparkSqlBuilder.buildUniqueRowsSparkSqlQuery( true );

    this
      .logSqlQuery( sqlQuery,
        BaseMessages.getString( PKG, MSG_SQL_QUERY_REJECTED_ROWS, uniqueRowsAelMeta.getStepName() ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_EXECUTING_SQL_QUERY_REJECTED_ROWS ) );
    long startTime = System.currentTimeMillis();
    outputDuplicateRowsDataFrame = spark.sql( sqlQuery );

    // count() runs the query over everything upstream: only when debug logging is on
    if ( LOG.isDebug() ) {
      long duplicateRowCount = outputDuplicateRowsDataFrame.count();
      LOG.logDebug( BaseMessages.getString( PKG, MSG_DUPLICATE_ROWS_QUERY_EXECUTED, duplicateRowCount, System.currentTimeMillis() - startTime ) );
    }

    this.logDataFrame( outputDuplicateRowsDataFrame, BaseMessages.getString( PKG, MSG_DATAFRAME_SCHEMA_REJECTED_ROWS ) );

    return outputDuplicateRowsDataFrame;
  }

  protected void logDataFrame( Dataset<org.apache.spark.sql.Row> dataFrame, String message ) {
    if ( !LOG.isRowLevel() ) {
      return; // show() would run a Spark job over everything upstream
    }
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_DATAFRAME_SCHEMA, message ) );
    dataFrame.printSchema();
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_DATAFRAME_TABLE, message ) );
    dataFrame.show();
  }

  protected void logSqlQuery( String sqlQuery, String message ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_SQL_QUERY, message, sqlQuery ) );
  }

  /**
   * Abstract method that subclasses must implement.  Each subclass (UniqueRows and UniquRowsByHashSet) will have
   * different Meta objects.  But they will all map to the same GroupByAelMeta objects.
   *
   * @param inRowMeta  - Meta for incoming rows
   * @param outRowMeta - Meta for outgoing rows
   * @return
   */
  protected abstract UniqueRowsAelMeta mapToUniqueRowsAelMeta( RowMetaInterface inRowMeta,
                                                               RowMetaInterface outRowMeta );
}
