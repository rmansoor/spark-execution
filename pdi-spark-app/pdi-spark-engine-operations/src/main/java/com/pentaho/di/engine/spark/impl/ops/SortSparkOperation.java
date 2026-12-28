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

import com.pentaho.di.engine.spark.annotations.DatasetTunable;
import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.functions.FileInputConverterFunction;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.sort.SortRowsMeta;

import java.util.Optional;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.upper;

/**
 * SortSparkOperation
 * <p>
 * Houses logic need to run the Sort Step in Spark
 */
@DatasetTunable
@SparkOperationMapping( stepIds = { "SortRows" } )
public class SortSparkOperation extends BaseSparkOperation {
  private static final long serialVersionUID = 1778585150509557393L;
  private static final Class<?> PKG = SortSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( SortSparkOperation.class );

  // Message keys
  private static final String INITIALIZING_OPERATION = "SortSparkOperation.InitializingOperation";
  private static final String OPERATION_UUID = "SortSparkOperation.OperationUUID";
  private static final String TRANSFORMATION = "SortSparkOperation.Transformation";
  private static final String INITIALIZATION_COMPLETED = "SortSparkOperation.InitializationCompleted";
  private static final String CREATING_FACTORY = "SortSparkOperation.CreatingFactory";
  private static final String STARTING_APPLY = "SortSparkOperation.StartingApply";
  private static final String RETRIEVING_SORT_METADATA = "SortSparkOperation.RetrievingSortMetadata";
  private static final String SORT_METADATA_RETRIEVED = "SortSparkOperation.SortMetadataRetrieved";
  private static final String RETRIEVING_INPUT_DATASET = "SortSparkOperation.RetrievingInputDataset";
  private static final String INPUT_DATASET_ROW_COUNT = "SortSparkOperation.InputDatasetRowCount";
  private static final String CONFIGURING_SORT_FIELDS = "SortSparkOperation.ConfiguringSortFields";
  private static final String SORT_FIELD_DETAILS = "SortSparkOperation.SortFieldDetails";
  private static final String BUILDING_SORT_COLUMNS = "SortSparkOperation.BuildingSortColumns";
  private static final String SORT_COLUMNS_BUILT = "SortSparkOperation.SortColumnsBuilt";
  private static final String EXECUTING_SORT_OPERATION = "SortSparkOperation.ExecutingSortOperation";
  private static final String SORT_OPERATION_COMPLETED = "SortSparkOperation.SortOperationCompleted";
  private static final String SETTING_SORTED_OUTPUT = "SortSparkOperation.SettingSortedOutput";
  private static final String SORTED_OUTPUT_SET = "SortSparkOperation.SortedOutputSet";
  private static final String APPLY_COMPLETED_SUCCESSFULLY = "SortSparkOperation.ApplyCompletedSuccessfully";
  private static final String PERFORMANCE_BREAKDOWN = "SortSparkOperation.PerformanceBreakdown";
  private static final String APPLY_FAILED = "SortSparkOperation.ApplyFailed";
  private static final String EXCEPTION_TYPE = "SortSparkOperation.ExceptionType";
  private static final String CAUSED_BY = "SortSparkOperation.CausedBy";
  private static final String STARTING_BUILD_COLUMNS = "SortSparkOperation.StartingBuildColumns";
  private static final String INPUT_SCHEMA_FIELD_COUNT = "SortSparkOperation.InputSchemaFieldCount";
  private static final String BUILDING_COLUMN_COUNT = "SortSparkOperation.BuildingColumnCount";
  private static final String PROCESSING_SORT_COLUMN = "SortSparkOperation.ProcessingSortColumn";
  private static final String FIELD_FOUND_IN_SCHEMA = "SortSparkOperation.FieldFoundInSchema";
  private static final String CASE_SENSITIVE_SORT = "SortSparkOperation.CaseSensitiveSort";
  private static final String CASE_INSENSITIVE_SORT = "SortSparkOperation.CaseInsensitiveSort";
  private static final String APPLYING_DESCENDING_ORDER = "SortSparkOperation.ApplyingDescendingOrder";
  private static final String SORT_COLUMN_CONFIGURED = "SortSparkOperation.SortColumnConfigured";
  private static final String COLUMNS_BUILT_SUCCESSFULLY = "SortSparkOperation.ColumnsBuiltSuccessfully";

  private final transient StepMeta stepMeta;

  @SuppressWarnings( "unused" )
  private SortSparkOperation(
    Operation operation, Transformation transformation, StepMeta stepMeta, JavaSparkContext sparkContext,
    ExecutionContext executionContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OPERATION_UUID, operation.getId() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, TRANSFORMATION, transformation.getId() ) );
    this.stepMeta = stepMeta;
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_FACTORY ) );
    return new SparkOperationFactory(
      SortSparkOperation::new, FileInputConverterFunction::new );
  }

  @Override
  public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_APPLY, operation.getId() ) );
    long startTime = System.currentTimeMillis();

    try {
      LOG.logRowlevel( BaseMessages.getString( PKG, RETRIEVING_SORT_METADATA ) );
      SortRowsMeta sortMeta = MetaHelper.getTypedStepMeta( stepMeta, SortRowsMeta.class );
      LOG.logDebug( BaseMessages.getString( PKG, SORT_METADATA_RETRIEVED ) );

      LOG.logRowlevel( BaseMessages.getString( PKG, RETRIEVING_INPUT_DATASET ) );
      Dataset<Row> input = subscriber.getDatasetInput().orElseGet( this::emptyDataset );
      // count() runs a Spark job over everything upstream (for a file input: a full read). Only for row-level logs:
      // it made the sort read its input once more than needed on every run.
      if ( LOG.isRowLevel() ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_DATASET_ROW_COUNT, input.count() ) );
      }

      // Log sort configuration
      String[] fieldNames = sortMeta.getFieldName();
      boolean[] ascending = sortMeta.getAscending();
      boolean[] caseSensitive = sortMeta.getCaseSensitive();

      LOG.logDebug( BaseMessages.getString( PKG, CONFIGURING_SORT_FIELDS, fieldNames.length ) );
      for ( int i = 0; i < fieldNames.length; i++ ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, SORT_FIELD_DETAILS,
          ( i + 1 ), fieldNames[ i ], ( ascending[ i ] ? "ASC" : "DESC" ), caseSensitive[ i ] ) );
      }

      LOG.logDebug( BaseMessages.getString( PKG, BUILDING_SORT_COLUMNS ) );
      long columnBuildStart = System.currentTimeMillis();
      Column[] columns = buildColumns( sortMeta, input );
      long columnBuildDuration = System.currentTimeMillis() - columnBuildStart;
      LOG.logDebug( BaseMessages.getString( PKG, SORT_COLUMNS_BUILT, columnBuildDuration ) );

      LOG.logDebug( BaseMessages.getString( PKG, EXECUTING_SORT_OPERATION ) );
      long sortStartTime = System.currentTimeMillis();
      Dataset<Row> result = input.orderBy( columns );
      long sortDuration = System.currentTimeMillis() - sortStartTime;
      LOG.logDebug( BaseMessages.getString( PKG, SORT_OPERATION_COMPLETED, sortDuration ) );

      LOG.logRowlevel( BaseMessages.getString( PKG, SETTING_SORTED_OUTPUT ) );
      subscriber.setDatasetOutput( result );
      LOG.logDebug( BaseMessages.getString( PKG, SORTED_OUTPUT_SET ) );

      long totalDuration = System.currentTimeMillis() - startTime;
      LOG.logDebug( BaseMessages.getString( PKG, APPLY_COMPLETED_SUCCESSFULLY, totalDuration ) );
      LOG.logRowlevel( BaseMessages.getString( PKG, PERFORMANCE_BREAKDOWN, columnBuildDuration, sortDuration ) );

    } catch ( Exception e ) {
      long duration = System.currentTimeMillis() - startTime;
      LOG.logError( BaseMessages.getString( PKG, APPLY_FAILED, duration, e.getMessage() ), e );
      LOG.logError( BaseMessages.getString( PKG, EXCEPTION_TYPE, e.getClass().getName() ) );
      if ( e.getCause() != null ) {
        LOG.logError( BaseMessages.getString( PKG, CAUSED_BY, e.getCause().getClass().getName(), e.getCause().getMessage() ) );
      }
      throw e;
    }
  }

  /**
   * Converts SortRowsMeta object into a Column array which the SparkAPI uses to sort the data.
   *
   * @param sortMeta
   * @param input
   * @return columns : Column[]
   */
  private Column[] buildColumns( SortRowsMeta sortMeta, Dataset<Row> input ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, STARTING_BUILD_COLUMNS ) );
    StructType schema = input.schema();
    LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_SCHEMA_FIELD_COUNT, schema.fields().length ) );

    // Assume all these arrays are the same length; if not there's an issue in Kettle Core (#UseObjectsNextTime)
    String[] fieldNames = sortMeta.getFieldName();
    boolean[] ascending = sortMeta.getAscending();
    boolean[] caseSensitive = sortMeta.getCaseSensitive();

    LOG.logRowlevel( BaseMessages.getString( PKG, BUILDING_COLUMN_COUNT, fieldNames.length ) );
    Column[] columns = new Column[ fieldNames.length ];
    for ( int i = 0; i < fieldNames.length; i++ ) {
      String fieldName = fieldNames[ i ];
      LOG.logRowlevel( BaseMessages.getString( PKG, PROCESSING_SORT_COLUMN, ( i + 1 ), fieldName ) );

      int schemaIndex = schema.fieldIndex( fieldName );
      DataType dataType = schema.fields()[ schemaIndex ].dataType();
      LOG.logRowlevel( BaseMessages.getString( PKG, FIELD_FOUND_IN_SCHEMA, fieldName, schemaIndex, dataType.typeName() ) );

      Column column = col( fieldNames[ i ] );

      if ( DataTypes.StringType.equals( dataType ) ) {
        if ( caseSensitive[ i ] ) {
          LOG.logRowlevel( BaseMessages.getString( PKG, CASE_SENSITIVE_SORT, fieldName ) );
        } else {
          LOG.logRowlevel( BaseMessages.getString( PKG, CASE_INSENSITIVE_SORT, fieldName ) );
          column = upper( column );
        }
      }

      if ( !ascending[ i ] ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, APPLYING_DESCENDING_ORDER, fieldName ) );
        //note that desc must be applied after the upper or spark throws Unsupported exception
        column = column.desc();
      }

      columns[ i ] = column;
      LOG.logRowlevel( BaseMessages.getString( PKG, SORT_COLUMN_CONFIGURED, ( i + 1 ), fieldName ) );

    }

    LOG.logRowlevel( BaseMessages.getString( PKG, COLUMNS_BUILT_SUCCESSFULLY, columns.length ) );
    return columns;
  }
}
