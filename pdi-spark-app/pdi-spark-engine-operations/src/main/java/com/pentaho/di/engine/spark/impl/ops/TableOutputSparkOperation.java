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
import com.pentaho.di.engine.spark.impl.events.FinalOperationEvent;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.functions.KettleToSparkRowFunction;
import com.pentaho.di.engine.spark.impl.ops.util.TableOutputAction;
import com.pentaho.di.engine.spark.impl.ops.util.TableOutputActionFactory;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructField;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.util.Utils;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.tableoutput.TableOutputMeta;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

@DatasetTunable
@SparkOperationMapping( stepIds = { "TableOutput" } )
public class TableOutputSparkOperation extends BaseSparkOperation {

  private static final Class<?> PKG = TableOutputSparkOperation.class;
  private static final String DOT = ".";
  private static final LogChannelInterface LOG = new LogChannel( TableOutputSparkOperation.class );

  // Message keys
  private static final String MSG_TABLENAME_NULL = "TableOutputSparkOperation.TableNameNull";
  private static final String INITIALIZING_OPERATION = "TableOutputSparkOperation.InitializingOperation";
  private static final String OPERATION_UUID = "TableOutputSparkOperation.OperationUUID";
  private static final String IS_FINAL_OPERATION = "TableOutputSparkOperation.IsFinalOperation";
  private static final String TRUNCATE_TABLE = "TableOutputSparkOperation.TruncateTable";
  private static final String SPECIFY_FIELDS = "TableOutputSparkOperation.SpecifyFields";
  private static final String INITIALIZATION_COMPLETED = "TableOutputSparkOperation.InitializationCompleted";
  private static final String STARTING_APPLY = "TableOutputSparkOperation.StartingApply";
  private static final String INPUT_DATASET_OBTAINED = "TableOutputSparkOperation.InputDatasetObtained";
  private static final String DATASET_SCHEMA = "TableOutputSparkOperation.DatasetSchema";
  private static final String DATASET_OUTPUT_SET = "TableOutputSparkOperation.DatasetOutputSet";
  private static final String APPLY_COMPLETED = "TableOutputSparkOperation.ApplyCompleted";
  private static final String STARTING_TABLE_OUTPUT_ACTION = "TableOutputSparkOperation.StartingTableOutputAction";
  private static final String TARGET_TABLE = "TableOutputSparkOperation.TargetTable";
  private static final String TABLE_OUTPUT_ACTION_CREATED = "TableOutputSparkOperation.TableOutputActionCreated";
  private static final String FIELD_MAPPING_ENABLED = "TableOutputSparkOperation.FieldMappingEnabled";
  private static final String STREAM_FIELDS_COUNT = "TableOutputSparkOperation.StreamFieldsCount";
  private static final String DATABASE_FIELDS_COUNT = "TableOutputSparkOperation.DatabaseFieldsCount";
  private static final String DATASET_FIELDS_COUNT = "TableOutputSparkOperation.DatasetFieldsCount";
  private static final String DROPPING_FIELD = "TableOutputSparkOperation.DroppingField";
  private static final String RENAMING_FIELD = "TableOutputSparkOperation.RenamingField";
  private static final String FIELD_MAPPING_COMPLETED = "TableOutputSparkOperation.FieldMappingCompleted";
  private static final String FIELD_MAPPING_DISABLED = "TableOutputSparkOperation.FieldMappingDisabled";
  private static final String TRUNCATING_TABLE = "TableOutputSparkOperation.TruncatingTable";
  private static final String TABLE_TRUNCATED_SUCCESSFULLY = "TableOutputSparkOperation.TableTruncatedSuccessfully";
  private static final String TABLE_TRUNCATION_DISABLED = "TableOutputSparkOperation.TableTruncationDisabled";
  private static final String INSERTING_DATA_INTO_TABLE = "TableOutputSparkOperation.InsertingDataIntoTable";
  private static final String DATA_INSERTED_SUCCESSFULLY = "TableOutputSparkOperation.DataInsertedSuccessfully";
  private static final String SENDING_COMPLETION_EVENT = "TableOutputSparkOperation.SendingCompletionEvent";
  private static final String FINAL_EVENT_SENT = "TableOutputSparkOperation.FinalEventSent";
  private static final String NOT_FINAL_OPERATION = "TableOutputSparkOperation.NotFinalOperation";
  private static final String TABLE_OUTPUT_ACTION_COMPLETED = "TableOutputSparkOperation.TableOutputActionCompleted";
  private static final String ERROR_IN_TABLE_OUTPUT_ACTION = "TableOutputSparkOperation.ErrorInTableOutputAction";
  private static final String FETCHING_TABLE_NAME = "TableOutputSparkOperation.FetchingTableName";
  private static final String SCHEMA_NAME = "TableOutputSparkOperation.SchemaName";
  private static final String TABLE_NAME = "TableOutputSparkOperation.TableName";
  private static final String USING_TABLE_NAME_WITHOUT_SCHEMA = "TableOutputSparkOperation.UsingTableNameWithoutSchema";
  private static final String USING_FULLY_QUALIFIED_TABLE_NAME = "TableOutputSparkOperation.UsingFullyQualifiedTableName";

  private final transient TransMeta transMeta;
  private final transient TableOutputMeta outputMeta;
  private final transient JavaSparkContext sparkContext;
  private final boolean isFinalOperation;

  @SuppressWarnings( "unused" )
  public TableOutputSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                    JavaSparkContext sparkContext, ExecutionContext executionContext ) {

    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OPERATION_UUID, operation.getId() ) );

    this.transMeta = stepMeta.getParentTransMeta();
    outputMeta = MetaHelper.getTypedStepMeta( stepMeta, TableOutputMeta.class );
    this.sparkContext = sparkContext;
    this.isFinalOperation = operation.getHopsOut() == null || operation.getHopsOut().isEmpty();

    LOG.logRowlevel( BaseMessages.getString( PKG, IS_FINAL_OPERATION, isFinalOperation ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, TRUNCATE_TABLE, outputMeta.truncateTable() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, SPECIFY_FIELDS, outputMeta.specifyFields() ) );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( TableOutputSparkOperation::new, KettleToSparkRowFunction::new );
  }

  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  @Override public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_APPLY, getId() ) );

    final Dataset<Row> input = subscriber.getDatasetInput().orElseGet( this::emptyDataset ).cache();
    LOG.logDebug( BaseMessages.getString( PKG, INPUT_DATASET_OBTAINED ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, DATASET_SCHEMA, input.schema().treeString() ) );

    tableOutputAction( input );

    subscriber.setDatasetOutput( input );
    LOG.logDebug( BaseMessages.getString( PKG, DATASET_OUTPUT_SET ) );
    LOG.logDebug( BaseMessages.getString( PKG, APPLY_COMPLETED, getId() ) );
  }

  private void tableOutputAction( Dataset<Row> rowDataset ) {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_TABLE_OUTPUT_ACTION ) );

    try {
      String table = fetchTable();
      LOG.logDebug( BaseMessages.getString( PKG, TARGET_TABLE, table ) );

      TableOutputAction tableOutputAction = TableOutputActionFactory.createTableOutputAction( transMeta, outputMeta );
      LOG.logRowlevel( BaseMessages.getString( PKG, TABLE_OUTPUT_ACTION_CREATED ) );

      if ( outputMeta.specifyFields() ) {
        LOG.logDebug( BaseMessages.getString( PKG, FIELD_MAPPING_ENABLED ) );
        String[] fieldStream = outputMeta.getFieldStream();
        String[] fieldDatabase = outputMeta.getFieldDatabase();
        LOG.logRowlevel( BaseMessages.getString( PKG, STREAM_FIELDS_COUNT, fieldStream.length ) );
        LOG.logRowlevel( BaseMessages.getString( PKG, DATABASE_FIELDS_COUNT, fieldDatabase.length ) );

        List<String> streamList = Arrays.asList( fieldStream );
        StructField[] fields = rowDataset.schema().fields();
        LOG.logRowlevel( BaseMessages.getString( PKG, DATASET_FIELDS_COUNT, fields.length ) );

        // Drop fields not in the stream list
        for ( StructField field : fields ) {
          if ( !streamList.contains( field.name() ) ) {
            LOG.logRowlevel( BaseMessages.getString( PKG, DROPPING_FIELD, field.name() ) );
            rowDataset = rowDataset.drop( field.name() );
          }
        }

        // Rename fields to match database column names
        for ( int i = 0; i < fieldStream.length; i++ ) {
          String constructedName = tableOutputAction.constructColumnName( table, fieldDatabase[ i ] );
          LOG.logRowlevel( BaseMessages.getString( PKG, RENAMING_FIELD, fieldStream[ i ], constructedName ) );
          rowDataset = rowDataset
            .withColumnRenamed( fieldStream[ i ], constructedName );
        }
        LOG.logDebug( BaseMessages.getString( PKG, FIELD_MAPPING_COMPLETED ) );
      } else {
        LOG.logRowlevel( BaseMessages.getString( PKG, FIELD_MAPPING_DISABLED ) );
      }

      if ( outputMeta.truncateTable() ) {
        LOG.logDebug( BaseMessages.getString( PKG, TRUNCATING_TABLE, table ) );
        tableOutputAction.truncateTable( table );
        LOG.logDebug( BaseMessages.getString( PKG, TABLE_TRUNCATED_SUCCESSFULLY ) );
      } else {
        LOG.logRowlevel( BaseMessages.getString( PKG, TABLE_TRUNCATION_DISABLED ) );
      }

      LOG.logDebug( BaseMessages.getString( PKG, INSERTING_DATA_INTO_TABLE, table ) );
      tableOutputAction.insertIntoTable( table, rowDataset );
      LOG.logDebug( BaseMessages.getString( PKG, DATA_INSERTED_SUCCESSFULLY, table ) );

      // If this is a terminal step (no output hops) tell the driver we are done.
      if ( isFinalOperation ) {
        LOG.logDebug( BaseMessages.getString( PKG, SENDING_COMPLETION_EVENT ) );
        FinalOperationEvent.sendEvent( sparkContext, getUUID() );
        LOG.logDebug( BaseMessages.getString( PKG, FINAL_EVENT_SENT ) );
      } else {
        LOG.logRowlevel( BaseMessages.getString( PKG, NOT_FINAL_OPERATION ) );
      }

      LOG.logDebug( BaseMessages.getString( PKG, TABLE_OUTPUT_ACTION_COMPLETED ) );

    } catch ( Exception e ) {
      LOG.logError( BaseMessages.getString( PKG, ERROR_IN_TABLE_OUTPUT_ACTION, e.getMessage() ), e );
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
    }
  }

  String fetchTable() throws IOException {
    LOG.logRowlevel( BaseMessages.getString( PKG, FETCHING_TABLE_NAME ) );
    String schema = outputMeta.getSchemaName();
    String table = outputMeta.getTableName();

    LOG.logRowlevel( BaseMessages.getString( PKG, SCHEMA_NAME, ( Utils.isEmpty( schema ) ? "<empty>" : schema ) ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, TABLE_NAME, ( table == null || table.isEmpty() ? "<empty>" : table ) ) );

    if ( table == null || table.isEmpty() ) {
      LOG.logError( BaseMessages.getString( PKG, MSG_TABLENAME_NULL ) );
      throw new IOException( BaseMessages.getString( PKG, MSG_TABLENAME_NULL ) );
    }

    String fullTableName;
    if ( Utils.isEmpty( schema ) ) {
      fullTableName = table;
      LOG.logRowlevel( BaseMessages.getString( PKG, USING_TABLE_NAME_WITHOUT_SCHEMA, fullTableName ) );
    } else {
      fullTableName = schema + DOT + table;
      LOG.logRowlevel( BaseMessages.getString( PKG, USING_FULLY_QUALIFIED_TABLE_NAME, fullTableName ) );
    }

    return fullTableName;
  }
}
