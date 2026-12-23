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
import com.pentaho.di.engine.spark.impl.exception.SparkOperationException;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.engine.spark.impl.ops.util.JoinTuner;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Column;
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
import org.pentaho.di.trans.steps.mergejoin.MergeJoinMeta;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;

@DatasetTunable @JoinTunable
@SparkOperationMapping( stepIds = { "MergeJoin" } )
public class MergeJoinSparkOperation extends BaseSparkOperation implements JoinTuner {
  private static final Class<?> PKG = MergeJoinSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( MergeJoinSparkOperation.class );

  //messages
  private static final String INITIALIZING_OPERATION = "MergeJoinSparkOperation.InitializingOperation";
  private static final String MERGE_JOIN_CONFIGURATION = "MergeJoinSparkOperation.MergeJoinConfiguration";
  private static final String JOIN_TYPE = "MergeJoinSparkOperation.JoinType";
  private static final String KEY_FIELDS_1_COUNT = "MergeJoinSparkOperation.KeyFields1Count";
  private static final String KEY_FIELDS_2_COUNT = "MergeJoinSparkOperation.KeyFields2Count";
  private static final String INITIALIZATION_COMPLETED = "MergeJoinSparkOperation.InitializationCompleted";
  private static final String APPLYING_OPERATION = "MergeJoinSparkOperation.ApplyingOperation";
  private static final String RECEIVED_INPUT_DATASETS = "MergeJoinSparkOperation.ReceivedInputDatasets";
  private static final String MERGE_JOIN_EXPECTS_2_INPUTS = "MergeJoinSparkOperation.MergeJoinStepExpects2Inputs";
  private static final String INPUT_STEPS = "MergeJoinSparkOperation.InputSteps";
  private static final String LOADED_FIRST_DATASET = "MergeJoinSparkOperation.LoadedFirstDataset";
  private static final String LOADED_SECOND_DATASET = "MergeJoinSparkOperation.LoadedSecondDataset";
  private static final String JOIN_KEY_FIELDS = "MergeJoinSparkOperation.JoinKeyFields";
  private static final String JOIN_KEY_FIELDS_2 = "MergeJoinSparkOperation.JoinKeyFields2";
  private static final String BUILDING_JOIN_CRITERIA = "MergeJoinSparkOperation.BuildingJoinCriteria";
  private static final String JOIN_TYPE_MAPPING = "MergeJoinSparkOperation.JoinTypeMapping";
  private static final String APPLYING_JOIN_TUNING = "MergeJoinSparkOperation.ApplyingJoinTuning";
  private static final String EXECUTING_JOIN = "MergeJoinSparkOperation.ExecutingJoin";
  private static final String JOIN_RESULT_SCHEMA = "MergeJoinSparkOperation.JoinResultSchema";
  private static final String OPERATION_COMPLETED = "MergeJoinSparkOperation.OperationCompleted";
  private static final String MAPPING_JOIN_TYPE = "MergeJoinSparkOperation.MappingJoinType";
  private static final String USING_INNER_JOIN = "MergeJoinSparkOperation.UsingInnerJoin";
  private static final String USING_LEFT_OUTER_JOIN = "MergeJoinSparkOperation.UsingLeftOuterJoin";
  private static final String USING_RIGHT_OUTER_JOIN = "MergeJoinSparkOperation.UsingRightOuterJoin";
  private static final String USING_FULL_OUTER_JOIN = "MergeJoinSparkOperation.UsingFullOuterJoin";
  private static final String UNSUPPORTED_JOIN_TYPE = "MergeJoinSparkOperation.UnsupportedJoinType";
  private static final String BUILDING_JOIN_CRITERIA_WITH_PAIRS = "MergeJoinSparkOperation.BuildingJoinCriteriaWithPairs";
  private static final String JOIN_CONDITION = "MergeJoinSparkOperation.JoinCondition";
  private static final String JOIN_CRITERIA_BUILT = "MergeJoinSparkOperation.JoinCriteriaBuilt";
  private static final String FIRST_STEP_NOT_FOUND = "MergeJoinSparkOperation.FirstStepDataNotFound";
  private static final String SECOND_STEP_NOT_FOUND = "MergeJoinSparkOperation.SecondStepDataNotFound";
  private static final String JOIN_TYPE_NOT_SUPPORTED = "MergeJoinSparkOperation.JoinTypeNotSupported";

  private static final String INNER = "INNER";
  private static final String LEFT_OUTER = "LEFT OUTER";
  private static final String RIGHT_OUTER = "RIGHT OUTER";
  private static final String FULL_OUTER = "FULL OUTER";

  // Spark Tuning
  protected FunctionLogger operationLogger = FunctionLogger.empty();
  @SparkTuningSetting( key = "join.broadcast.stepName", type = String.class )
  protected String joinBroadcastStepName;
  private transient MergeJoinMeta meta;

  public MergeJoinSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                  JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );
    this.meta = MetaHelper.getTypedStepMeta( stepMeta, MergeJoinMeta.class );

    LOG.logRowlevel( BaseMessages.getString( PKG, MERGE_JOIN_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, JOIN_TYPE, meta.getJoinType() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, KEY_FIELDS_1_COUNT, meta.getKeyFields1() != null ? meta.getKeyFields1().length : 0 ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, KEY_FIELDS_2_COUNT, meta.getKeyFields2() != null ? meta.getKeyFields2().length : 0 ) );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( MergeJoinSparkOperation::new );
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
    Preconditions
      .checkArgument( inputs.size() == 2, BaseMessages.getString( PKG, MERGE_JOIN_EXPECTS_2_INPUTS ) );

    List<StreamInterface> streams = meta.getStepIOMeta().getInfoStreams();
    String stepName1 = streams.get( 0 ).getStepname();
    String stepName2 = streams.get( 1 ).getStepname();
    LOG.logDebug( BaseMessages.getString( PKG, INPUT_STEPS, stepName1, stepName2 ) );

    Dataset<Row> input1 = inputs.entrySet().stream()
      .filter( e -> e.getKey().getId().equals( stepName1 ) ).map( Map.Entry::getValue )
      .findFirst().orElseThrow( () -> new RuntimeException( BaseMessages.getString( PKG, FIRST_STEP_NOT_FOUND ) ) );
    LOG.logDebug( BaseMessages.getString( PKG, LOADED_FIRST_DATASET, stepName1 ) );

    Dataset<Row> input2 = inputs.entrySet().stream()
      .filter( e -> e.getKey().getId().equals( stepName2 ) ).map( Map.Entry::getValue )
      .findFirst().orElseThrow( () -> new RuntimeException( BaseMessages.getString( PKG, SECOND_STEP_NOT_FOUND ) ) );
    LOG.logDebug( BaseMessages.getString( PKG, LOADED_SECOND_DATASET, stepName2 ) );

    String[] columns1 = meta.getKeyFields1();
    String[] columns2 = meta.getKeyFields2();
    LOG.logDebug( BaseMessages.getString( PKG, JOIN_KEY_FIELDS, String.join( ", ", columns1 ) ) );
    LOG.logDebug( BaseMessages.getString( PKG, JOIN_KEY_FIELDS_2, String.join( ", ", columns2 ) ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, BUILDING_JOIN_CRITERIA ) );
    Column columCriteria = columnCriteria( input1, columns1, input2, columns2 );

    String originalJoinType = meta.getJoinType();
    String joinType = joinType( originalJoinType );
    LOG.logDebug( BaseMessages.getString( PKG, JOIN_TYPE_MAPPING, originalJoinType, joinType ) );

    // apply join tuning if applicable
    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_JOIN_TUNING ) );
    input1 = applyJoinTuning( stepName1, input1 );
    input2 = applyJoinTuning( stepName2, input2 );

    LOG.logDebug( BaseMessages.getString( PKG, EXECUTING_JOIN ) );
    Dataset<Row> result = input1.join( input2, columCriteria, joinType );
    LOG.logRowlevel( BaseMessages.getString( PKG, JOIN_RESULT_SCHEMA, result.schema().fields().length ) );

    LOG.logDebug( BaseMessages.getString( PKG, OPERATION_COMPLETED, getId() ) );
    sub.setDatasetOutput( result );
  }

  /**
   * Maps Kettle JoinType String to Spark Join Type
   *
   * @param joinType
   * @return JoinType (Spark API)
   */
  private String joinType( String joinType ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, MAPPING_JOIN_TYPE, joinType ) );
    switch ( joinType ) {
      case INNER:
        LOG.logRowlevel( BaseMessages.getString( PKG, USING_INNER_JOIN ) );
        return INNER;
      case LEFT_OUTER:
        LOG.logRowlevel( BaseMessages.getString( PKG, USING_LEFT_OUTER_JOIN ) );
        return "LEFT";
      case RIGHT_OUTER:
        LOG.logRowlevel( BaseMessages.getString( PKG, USING_RIGHT_OUTER_JOIN ) );
        return "RIGHT";
      case FULL_OUTER:
        LOG.logRowlevel( BaseMessages.getString( PKG, USING_FULL_OUTER_JOIN ) );
        return "FULL";
      default:
        LOG.logError( BaseMessages.getString( PKG, UNSUPPORTED_JOIN_TYPE, joinType ) );
        throw new SparkOperationException( BaseMessages.getString( PKG, JOIN_TYPE_NOT_SUPPORTED, joinType ) );
    }
  }

  /**
   * Creates the column criteria used to join based on the 2 Input Datasets and their column names from the meta data
   *
   * @param input1
   * @param columns1
   * @param input2
   * @param columns2
   * @return Column (Spark API)
   */
  private Column columnCriteria( Dataset<Row> input1, String[] columns1, Dataset<Row> input2, String[] columns2 ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, BUILDING_JOIN_CRITERIA_WITH_PAIRS, columns1.length ) );

    // Arrays must be equal size and are a pair (Hash map would have been great for this type of thing)
    Column criteria = null;
    for ( int i = 0; i < columns1.length; i++ ) {
      Column criteriaN = input1.col( columns1[ i ] ).equalTo( input2.col( columns2[ i ] ) );
      LOG.logRowlevel( BaseMessages.getString( PKG, JOIN_CONDITION, i + 1, columns1[ i ], columns2[ i ] ) );

      if ( i == 0 ) {
        criteria = criteriaN;
      } else {
        criteria = criteria.and( criteriaN );
      }
    }

    LOG.logRowlevel( BaseMessages.getString( PKG, JOIN_CRITERIA_BUILT, columns1.length ) );
    return criteria;
  }

  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }
}
