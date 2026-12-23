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

import com.google.common.collect.ImmutableList;
import com.pentaho.di.engine.spark.annotations.DatasetTunable;
import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.functions.KettleFilterFunction;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.filterrows.FilterRowsMeta;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@DatasetTunable
@SparkOperationMapping( stepIds = { "FilterRows" } )
public class FilterSparkOperation extends BaseSparkOperation {
  private static final Class<?> PKG = FilterSparkOperation.class;

  // Message keys
  private static final String INITIALIZING_OPERATION = "FilterSparkOperation.InitializingOperation";
  private static final String OPERATION_UUID = "FilterSparkOperation.OperationUUID";
  private static final String TRUE_STEP_NAME = "FilterSparkOperation.TrueStepName";
  private static final String FALSE_STEP_NAME = "FilterSparkOperation.FalseStepName";
  private static final String FILTER_CONDITION = "FilterSparkOperation.FilterCondition";
  private static final String STARTING_APPLY = "FilterSparkOperation.StartingApply";
  private static final String CREATED_STRUCT_TYPE = "FilterSparkOperation.CreatedStructType";
  private static final String INPUT_DATASET_OBTAINED = "FilterSparkOperation.InputDatasetObtained";
  private static final String TRUE_STEP_CONFIG = "FilterSparkOperation.TrueStepConfiguration";
  private static final String FALSE_STEP_CONFIG = "FilterSparkOperation.FalseStepConfiguration";
  private static final String OUTPUT_GROUPS_CREATED = "FilterSparkOperation.OutputGroupsCreated";
  private static final String FOUND_STEP_METADATA = "FilterSparkOperation.FoundStepMetadata";
  private static final String CREATING_ACCEPTED_DATASET = "FilterSparkOperation.CreatingAcceptedDataset";
  private static final String CREATING_REJECTED_DATASET = "FilterSparkOperation.CreatingRejectedDataset";
  private static final String USING_DIRECTED_OUTPUT = "FilterSparkOperation.UsingDirectedOutput";
  private static final String ADDING_ACCEPTED_TO_TRUE = "FilterSparkOperation.AddingAcceptedToTrue";
  private static final String ADDING_REJECTED_TO_FALSE = "FilterSparkOperation.AddingRejectedToFalse";
  private static final String ADDING_EMPTY_TO_NONE = "FilterSparkOperation.AddingEmptyToNone";
  private static final String DIRECTED_OUTPUT_COMPLETED = "FilterSparkOperation.DirectedOutputCompleted";
  private static final String USING_DEFAULT_OUTPUT = "FilterSparkOperation.UsingDefaultOutput";
  private static final String SET_ACCEPTED_AS_DEFAULT = "FilterSparkOperation.SetAcceptedAsDefault";
  private static final String APPLY_COMPLETED = "FilterSparkOperation.ApplyCompleted";
  private static final String NONE_TEXT = "FilterSparkOperation.None";

  private static final String TRUE = "TRUE";
  private static final String FALSE = "FALSE";
  private static final String NONE = "NONE";

  private final transient TransMeta transMeta;
  private final transient FilterRowsMeta filterMeta;
  // Logging
  private static final LogChannelInterface LOG = new LogChannel( FilterSparkOperation.class );

  FilterSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                        JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    super( operation );
    transMeta = stepMeta.getParentTransMeta();
    filterMeta = MetaHelper.getTypedStepMeta( stepMeta, FilterRowsMeta.class );

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OPERATION_UUID, getUUID() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, TRUE_STEP_NAME, filterMeta.getTrueStepname() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, FALSE_STEP_NAME, filterMeta.getFalseStepname() ) );
    if ( filterMeta.getCondition() != null ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, FILTER_CONDITION, filterMeta.getCondition().toString() ) );
    }
  }

  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( FilterSparkOperation::new, KettleFilterFunction::new );
  }


  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  @Override public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, STARTING_APPLY, getId() ) );

    StructType structType = new StructTypeMapper( MetaHelper.getRowMeta( transMeta, operation.getId() ) ).schema();
    LOG.logRowlevel( BaseMessages.getString( PKG, CREATED_STRUCT_TYPE, structType.fields().length ) );

    SparkSession sparkSession = SparkSession.builder().getOrCreate();
    Dataset<Row> input = subscriber.getDatasetInput()
      .orElseGet( () -> sparkSession.emptyDataset( Encoders.row( structType ) ) );
    LOG.logDebug( BaseMessages.getString( PKG, INPUT_DATASET_OBTAINED ) );

    // Split expected output into groups: TRUE, FALSE, and NONE
    Optional<String> trueStepname = Optional.ofNullable( filterMeta.getTrueStepname() );
    Optional<String> falseStepname = Optional.ofNullable( filterMeta.getFalseStepname() );

    LOG.logRowlevel( BaseMessages.getString( PKG, TRUE_STEP_CONFIG,
      trueStepname.isPresent() ? trueStepname.get() : BaseMessages.getString( PKG, NONE_TEXT ) ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, FALSE_STEP_CONFIG,
      falseStepname.isPresent() ? falseStepname.get() : BaseMessages.getString( PKG, NONE_TEXT ) ) );

    Map<String, List<SparkOperation>> outputGroups = subscriber.getExpectedOutputs().stream()
      .collect( Collectors.groupingBy( sparkOperation -> {
        Optional<String> logicalId = sparkOperation.getLogicalOperation().map( Operation::getId );
        if ( trueStepname.isPresent() && logicalId.equals( trueStepname ) ) {
          return TRUE;
        }
        if ( falseStepname.isPresent() && logicalId.equals( falseStepname ) ) {
          return FALSE;
        }
        return NONE;
      } ) );

    LOG.logDebug( BaseMessages.getString( PKG, OUTPUT_GROUPS_CREATED,
      outputGroups.getOrDefault( TRUE, ImmutableList.of() ).size(),
      outputGroups.getOrDefault( FALSE, ImmutableList.of() ).size(),
      outputGroups.getOrDefault( NONE, ImmutableList.of() ).size() ) );

    // Define possible outputs
    final StepMeta stepMeta = transMeta.findStep( getId() );
    LOG.logRowlevel( BaseMessages.getString( PKG, FOUND_STEP_METADATA, stepMeta.getName() ) );

    LOG.logDebug( BaseMessages.getString( PKG, CREATING_ACCEPTED_DATASET ) );
    Dataset<Row> accepted =
      input.filter( new KettleFilterFunction( operationUUID, stepMeta, true, subscriber.getMetricsAccumulator() )
        .asFilterFunction( stepMeta.getStepID() ) );

    LOG.logDebug( BaseMessages.getString( PKG, CREATING_REJECTED_DATASET ) );
    //metrics was counted on truePredicate so we pass null for the false predicate
    Dataset<Row> rejected =
      input.filter( new KettleFilterFunction( operationUUID, stepMeta, false, MetricsAccumulator.empty() )
        .asFilterFunction( stepMeta.getStepID() ) );

    // Select behavior based on output, if true or false groups are non-empty direct output, otherwise use default
    if ( Stream.of( TRUE, FALSE ).anyMatch( outputGroups::containsKey ) ) {
      LOG.logDebug( BaseMessages.getString( PKG, USING_DIRECTED_OUTPUT ) );

      List<SparkOperation> trueOutputs = outputGroups.getOrDefault( TRUE, ImmutableList.of() );
      trueOutputs.forEach( output -> {
        LOG.logRowlevel( BaseMessages.getString( PKG, ADDING_ACCEPTED_TO_TRUE, output.getUUID() ) );
        subscriber.addDatasetOutput( output, accepted );
      });

      List<SparkOperation> falseOutputs = outputGroups.getOrDefault( FALSE, ImmutableList.of() );
      falseOutputs.forEach( output -> {
        LOG.logRowlevel( BaseMessages.getString( PKG, ADDING_REJECTED_TO_FALSE, output.getUUID() ) );
        subscriber.addDatasetOutput( output, rejected );
      });

      List<SparkOperation> noneOutputs = outputGroups.getOrDefault( NONE, ImmutableList.of() );
      noneOutputs.forEach( output -> {
        LOG.logRowlevel( BaseMessages.getString( PKG, ADDING_EMPTY_TO_NONE, output.getUUID() ) );
        subscriber.addDatasetOutput( output, sparkSession.emptyDataset( Encoders.row( structType ) ) );
      });

      LOG.logDebug( BaseMessages.getString( PKG, DIRECTED_OUTPUT_COMPLETED,
        trueOutputs.size(), falseOutputs.size(), noneOutputs.size() ) );
    } else {
      LOG.logDebug( BaseMessages.getString( PKG, USING_DEFAULT_OUTPUT ) );
      // Ignore grouping, send accepted rows to all outputs
      subscriber.setDatasetOutput( accepted );
      LOG.logRowlevel( BaseMessages.getString( PKG, SET_ACCEPTED_AS_DEFAULT ) );
    }

    LOG.logDebug( BaseMessages.getString( PKG, APPLY_COMPLETED, getId() ) );
  }
}

