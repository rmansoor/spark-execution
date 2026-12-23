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

import com.google.common.base.Preconditions;
import com.pentaho.di.engine.spark.annotations.DatasetTunable;
import com.pentaho.di.engine.spark.annotations.JoinTunable;
import com.pentaho.di.engine.spark.annotations.SparkTuningSetting;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.engine.spark.impl.ops.util.JoinTuner;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.step.errorhandling.StreamInterface;
import org.pentaho.di.trans.steps.mergerows.MergeRowsMeta;
import scala.collection.immutable.Seq;
import scala.jdk.CollectionConverters;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;

import static org.apache.spark.sql.functions.lit;

/**
 * Implements AEL native operation for PDI MergeRows (diff) step
 * <p>
 * Created by apreto, 2019/04/05
 */
@DatasetTunable @JoinTunable
@SparkOperationMapping( stepIds = { "MergeRows" } )
public class MergeRowsSparkOperation extends BaseSparkOperation implements JoinTuner {
  private static final Class<?> PKG = MergeRowsSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( MergeRowsSparkOperation.class );

  //messages
  private static final String INITIALIZING_OPERATION = "MergeRowsSparkOperation.InitializingOperation";
  private static final String MERGE_ROWS_CONFIGURATION = "MergeRowsSparkOperation.MergeRowsConfiguration";
  private static final String FLAG_FIELD = "MergeRowsSparkOperation.FlagField";
  private static final String KEY_FIELDS_COUNT = "MergeRowsSparkOperation.KeyFieldsCount";
  private static final String VALUE_FIELDS_COUNT = "MergeRowsSparkOperation.ValueFieldsCount";
  private static final String INITIALIZATION_COMPLETED = "MergeRowsSparkOperation.InitializationCompleted";
  private static final String APPLYING_OPERATION = "MergeRowsSparkOperation.ApplyingOperation";
  private static final String RECEIVED_INPUT_DATASETS = "MergeRowsSparkOperation.ReceivedInputDatasets";
  private static final String MERGE_ROWS_EXPECTS_2_INPUTS = "MergeRowsSparkOperation.MergeJoinStepExpects2Inputs";
  private static final String REFERENCE_AND_COMPARISON = "MergeRowsSparkOperation.ReferenceAndComparison";
  private static final String FLAG_OUTPUT_FIELD = "MergeRowsSparkOperation.FlagOutputField";
  private static final String LOADED_REFERENCE_DATASET = "MergeRowsSparkOperation.LoadedReferenceDataset";
  private static final String LOADED_COMPARISON_DATASET = "MergeRowsSparkOperation.LoadedComparisonDataset";
  private static final String APPLYING_JOIN_TUNING = "MergeRowsSparkOperation.ApplyingJoinTuning";
  private static final String KEY_FIELDS = "MergeRowsSparkOperation.KeyFields";
  private static final String VALUE_FIELDS = "MergeRowsSparkOperation.ValueFields";
  private static final String VALUE_FIELDS_NONE = "MergeRowsSparkOperation.ValueFieldsNone";
  private static final String COMPUTING_DELETED_ROWS = "MergeRowsSparkOperation.ComputingDeletedRows";
  private static final String DELETED_ROWS_DATASET_CREATED = "MergeRowsSparkOperation.DeletedRowsDatasetCreated";
  private static final String COMPUTING_NEW_ROWS = "MergeRowsSparkOperation.ComputingNewRows";
  private static final String NEW_ROWS_DATASET_CREATED = "MergeRowsSparkOperation.NewRowsDatasetCreated";
  private static final String COMPUTING_IDENTICAL_ROWS = "MergeRowsSparkOperation.ComputingIdenticalRows";
  private static final String IDENTICAL_ROWS_DATASET_CREATED = "MergeRowsSparkOperation.IdenticalRowsDatasetCreated";
  private static final String CREATING_INTERMEDIATE_UNION = "MergeRowsSparkOperation.CreatingIntermediateUnion";
  private static final String INTERMEDIATE_DATASET_CREATED = "MergeRowsSparkOperation.IntermediateDatasetCreated";
  private static final String COMPUTING_CHANGED_ROWS = "MergeRowsSparkOperation.ComputingChangedRows";
  private static final String CHANGED_ROWS_DATASET_CREATED = "MergeRowsSparkOperation.ChangedRowsDatasetCreated";
  private static final String ASSEMBLING_FINAL_OUTPUT = "MergeRowsSparkOperation.AssemblingFinalOutput";
  private static final String FINAL_OUTPUT_SCHEMA = "MergeRowsSparkOperation.FinalOutputSchema";
  private static final String OPERATION_COMPLETED = "MergeRowsSparkOperation.OperationCompleted";
  private static final String FIRST_STEP_NOT_FOUND = "MergeRowsSparkOperation.FirstStepDataNotFound";
  private static final String SECOND_STEP_NOT_FOUND = "MergeRowsSparkOperation.SecondStepDataNotFound";

  // values to be added to new flag column
  private static final String VALUE_IDENTICAL = "identical";
  private static final String VALUE_CHANGED = "changed";
  private static final String VALUE_NEW = "new";
  private static final String VALUE_DELETED = "deleted";

  // spark join types we use
  private static final String INNER_JOIN = "inner";
  private static final String LEFT_ANTI_JOIN = "leftanti";


  // Spark Tuning
  protected FunctionLogger operationLogger = FunctionLogger.empty();

  @SparkTuningSetting( key = "join.broadcast.stepName", type = String.class )
  protected String joinBroadcastStepName;
  private transient MergeRowsMeta meta;

  public MergeRowsSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                  JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );
    this.meta = MetaHelper.getTypedStepMeta( stepMeta, MergeRowsMeta.class );

    LOG.logRowlevel( BaseMessages.getString( PKG, MERGE_ROWS_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, FLAG_FIELD, meta.getFlagField() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, KEY_FIELDS_COUNT, meta.getKeyFields() != null ? meta.getKeyFields().length : 0 ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, VALUE_FIELDS_COUNT, meta.getValueFields() != null ? meta.getValueFields().length : 0 ) );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( MergeRowsSparkOperation::new );
  }

  @Override
  public String getJoinBroadcastStepName() {
    return this.joinBroadcastStepName;
  }

  @Override
  public void logTuningMessage( String message, Object... params ) {
    operationLogger.basic( BaseMessages.getString( this.getClass(), message, params ) );
  }

  @Override
  public void apply( Subscriber sub ) {
    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_OPERATION, getId() ) );
    operationLogger = Util.getOperationLogger( sub );

    Map<SparkOperation, Dataset<Row>> inputs = sub.getDatasetInputs();
    LOG.logDebug( BaseMessages.getString( PKG, RECEIVED_INPUT_DATASETS, inputs.size() ) );
    Preconditions.checkArgument( inputs.size() == 2, BaseMessages.getString( PKG, MERGE_ROWS_EXPECTS_2_INPUTS ) );

    List<StreamInterface> streams = meta.getStepIOMeta().getInfoStreams();
    String refStepName = streams.get( 0 ).getStepname();
    String compStepName = streams.get( 1 ).getStepname();
    LOG.logDebug( BaseMessages.getString( PKG, REFERENCE_AND_COMPARISON, refStepName, compStepName ) );

    String flagOutputField = meta.getFlagField();
    LOG.logRowlevel( BaseMessages.getString( PKG, FLAG_OUTPUT_FIELD, flagOutputField ) );

    Dataset<Row> referenceDs = inputs.entrySet().stream()
      .filter( e -> e.getKey().getId().equals( refStepName ) ).map( Map.Entry::getValue )
      .findFirst().orElseThrow( () -> new RuntimeException( BaseMessages.getString( PKG, FIRST_STEP_NOT_FOUND ) ) );
    LOG.logDebug( BaseMessages.getString( PKG, LOADED_REFERENCE_DATASET, refStepName ) );

    Dataset<Row> comparisionDs = inputs.entrySet().stream()
      .filter( e -> e.getKey().getId().equals( compStepName ) ).map( Map.Entry::getValue )
      .findFirst().orElseThrow( () -> new RuntimeException( BaseMessages.getString( PKG, SECOND_STEP_NOT_FOUND ) ) );
    LOG.logDebug( BaseMessages.getString( PKG, LOADED_COMPARISON_DATASET, compStepName ) );

    // apply join tuning if applicable
    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_JOIN_TUNING ) );
    referenceDs = applyJoinTuning( refStepName, referenceDs );
    comparisionDs = applyJoinTuning( compStepName, comparisionDs );

    // Implemented using the method described in the BACKLOG-26572 spike.

    Seq<String> keyColumns = toScalaSeq( meta.getKeyFields(), null );
    Seq<String> allColumns = toScalaSeq( meta.getKeyFields(), meta.getValueFields() );
    LOG.logDebug( BaseMessages.getString( PKG, KEY_FIELDS, String.join( ", ", meta.getKeyFields() ) ) );
    if ( meta.getValueFields() != null && meta.getValueFields().length > 0 ) {
      LOG.logDebug( BaseMessages.getString( PKG, VALUE_FIELDS, String.join( ", ", meta.getValueFields() ) ) );
    } else {
      LOG.logDebug( BaseMessages.getString( PKG, VALUE_FIELDS_NONE ) );
    }

    // Get reference column order for consistent schema across all datasets (BACKLOG-46097)
    // This ensures position-based unions don't swap columns when reference and comparison datasets
    // have different column orderings. Computed here so it can be applied to deletedDs as well,
    // since the USING join reorders columns (key-first) regardless of join type.
    List<String> refColumnOrder = Stream.of( referenceDs.columns() ).collect( Collectors.toList() );

    // obtain dataset with deleted
    LOG.logDebug( BaseMessages.getString( PKG, COMPUTING_DELETED_ROWS ) );
    Dataset<Row> deletedDs = referenceDs.join( comparisionDs, keyColumns, LEFT_ANTI_JOIN )
      .selectExpr( refColumnOrder.toArray( new String[ 0 ] ) ) // Reorder columns to match reference schema
      .withColumn( flagOutputField, lit( VALUE_DELETED ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, DELETED_ROWS_DATASET_CREATED, VALUE_DELETED ) );

    // obtain dataset with new
    LOG.logDebug( BaseMessages.getString( PKG, COMPUTING_NEW_ROWS ) );
    Dataset<Row> newDs = comparisionDs.join( referenceDs, keyColumns, LEFT_ANTI_JOIN )
      .selectExpr( refColumnOrder.toArray( new String[ 0 ] ) ) // Reorder columns to match reference schema
      .withColumn( flagOutputField, lit( VALUE_NEW ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, NEW_ROWS_DATASET_CREATED, VALUE_NEW ) );

    // calc unchanged (using only join fields from comparisionDs, to avoid getting other cols duplicated on result)
    LOG.logDebug( BaseMessages.getString( PKG, COMPUTING_IDENTICAL_ROWS ) );
    Dataset<Row> unchangedDs = referenceDs.join( comparisionDs.selectExpr( allColumns ), allColumns, INNER_JOIN )
      .selectExpr( refColumnOrder.toArray( new String[ 0 ] ) ) // Reorder columns to match reference schema
      .withColumn( flagOutputField, lit( VALUE_IDENTICAL ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, IDENTICAL_ROWS_DATASET_CREATED, VALUE_IDENTICAL ) );

    // calc changed - part1, calc union of deleted, new and unchanged
    LOG.logDebug( BaseMessages.getString( PKG, CREATING_INTERMEDIATE_UNION ) );
    Dataset<Row> delNewUnchangedDs = deletedDs.union( newDs ).union( unchangedDs );
    LOG.logRowlevel( BaseMessages.getString( PKG, INTERMEDIATE_DATASET_CREATED ) );

    // calc changed - part2, get changed rows (they are in comparisionDs, but not in delNewUnchangedDs)
    LOG.logDebug( BaseMessages.getString( PKG, COMPUTING_CHANGED_ROWS ) );
    // Build column order with flag field appended for final selectExpr (BACKLOG-46097)
    List<String> refColumnOrderWithFlag = Stream.concat(
      Stream.of( referenceDs.columns() ),
      Stream.of( flagOutputField )
    ).collect( Collectors.toList() );
    Dataset<Row> changedDs = comparisionDs.join( delNewUnchangedDs, keyColumns, LEFT_ANTI_JOIN )
      .withColumn( flagOutputField, lit( VALUE_CHANGED ) )
      .selectExpr(
        refColumnOrderWithFlag.toArray( new String[ 0 ] ) ); // Reorder columns to match reference schema with flag
    LOG.logRowlevel( BaseMessages.getString( PKG, CHANGED_ROWS_DATASET_CREATED, VALUE_CHANGED ) );

    // output will be union of deleted, new, unchanged and changed. IMPORTANT: Opted to not sort results due to
    // performance!
    LOG.logDebug( BaseMessages.getString( PKG, ASSEMBLING_FINAL_OUTPUT ) );
    Dataset<Row> output = delNewUnchangedDs.union( changedDs );
    LOG.logRowlevel( BaseMessages.getString( PKG, FINAL_OUTPUT_SCHEMA, output.schema().fields().length ) );

    LOG.logDebug( BaseMessages.getString( PKG, OPERATION_COMPLETED, getId() ) );
    sub.setDatasetOutput( output );
  }

  // helper method to return scala Seq from arrays. Concatenate 2 arrays if 2nd array is not null
  protected Seq<String> toScalaSeq( String[] str1, String[] str2 ) {
    List<String> strList = ( str2 == null ? Stream.of( str1 ) : Stream.concat( Stream.of( str1 ), Stream.of( str2 ) ) )
      .distinct().collect( Collectors.toList() );
    return CollectionConverters.CollectionHasAsScala( strList ).asScala().toSeq();
  }

  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }
}
