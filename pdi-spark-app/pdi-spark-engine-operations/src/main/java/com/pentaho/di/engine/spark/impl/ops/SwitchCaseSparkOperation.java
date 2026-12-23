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
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.functions.RowMappingFunction;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.value.ValueMetaBase;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.switchcase.SwitchCaseMeta;
import org.pentaho.di.trans.steps.switchcase.SwitchCaseTarget;

import java.sql.Timestamp;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.not;

/**
 * Native Spark Operation for the PDI Switch Case Step
 * <p>
 * Created by Miguel Oliveira - 2018/01/28
 */
@DatasetTunable
@SparkOperationMapping( stepIds = { "SwitchCase" } )
public class SwitchCaseSparkOperation extends BaseSparkOperation {

  private static final Class<?> PKG = SwitchCaseSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( SwitchCaseSparkOperation.class );
  private static final String DATE = "Date";

  // Message keys
  private static final String INITIALIZING_OPERATION = "SwitchCaseSparkOperation.InitializingOperation";
  private static final String SWITCH_CASE_CONFIGURED = "SwitchCaseSparkOperation.SwitchCaseConfigured";
  private static final String FIELD_NAME = "SwitchCaseSparkOperation.FieldName";
  private static final String CASE_VALUE_TYPE = "SwitchCaseSparkOperation.CaseValueType";
  private static final String IS_CONTAINS = "SwitchCaseSparkOperation.IsContains";
  private static final String DEFAULT_TARGET = "SwitchCaseSparkOperation.DefaultTarget";
  private static final String STEP_NAME = "SwitchCaseSparkOperation.StepName";
  private static final String INITIALIZATION_COMPLETED = "SwitchCaseSparkOperation.InitializationCompleted";
  private static final String APPLYING_OPERATION = "SwitchCaseSparkOperation.ApplyingOperation";
  private static final String EXPECTED_OUTPUTS_COUNT = "SwitchCaseSparkOperation.ExpectedOutputsCount";
  private static final String INPUT_DATASET_RETRIEVED = "SwitchCaseSparkOperation.InputDatasetRetrieved";
  private static final String CASE_MAPPINGS_GENERATED = "SwitchCaseSparkOperation.CaseMappingsGenerated";
  private static final String PROCESSING_CASE = "SwitchCaseSparkOperation.ProcessingCase";
  private static final String CASE_OUTPUT_ADDED = "SwitchCaseSparkOperation.CaseOutputAdded";
  private static final String FILTERING_REMAINING_ROWS = "SwitchCaseSparkOperation.FilteringRemainingRows";
  private static final String NO_CASE_CRITERIA = "SwitchCaseSparkOperation.NoCaseCriteria";
  private static final String ADDING_DEFAULT_CASE = "SwitchCaseSparkOperation.AddingDefaultCase";
  private static final String APPLY_COMPLETED = "SwitchCaseSparkOperation.ApplyCompleted";
  private static final String ADDING_OUTPUT = "SwitchCaseSparkOperation.AddingOutput";
  private static final String MAPPING_PARTITIONS = "SwitchCaseSparkOperation.MappingPartitions";
  private static final String DATASET_OUTPUT_ADDED = "SwitchCaseSparkOperation.DatasetOutputAdded";
  private static final String NO_MATCHING_OPERATION = "SwitchCaseSparkOperation.NoMatchingOperation";
  private static final String RESULT_DATASET_NULL = "SwitchCaseSparkOperation.ResultDatasetNull";
  private static final String CONVERTING_DATE_TO_TIMESTAMP = "SwitchCaseSparkOperation.ConvertingDateToTimestamp";
  private static final String DATE_CONVERTED_SUCCESSFULLY = "SwitchCaseSparkOperation.DateConvertedSuccessfully";
  private static final String FAILED_TO_PARSE_DATE_VALUE = "SwitchCaseSparkOperation.FailedToParseDateValue";
  private static final String BUILDING_CASE_VALUE_MAP = "SwitchCaseSparkOperation.BuildingCaseValueMap";
  private static final String CASE_VALUE_MAP_BUILT = "SwitchCaseSparkOperation.CaseValueMapBuilt";
  private static final String GROUPING_CASE_VALUE = "SwitchCaseSparkOperation.GroupingCaseValue";
  private static final String BUILDING_EXPRESSION = "SwitchCaseSparkOperation.BuildingExpression";
  private static final String EXPRESSION_MODE = "SwitchCaseSparkOperation.ExpressionMode";
  private static final String EXPRESSION_BUILT_SUCCESSFULLY = "SwitchCaseSparkOperation.ExpressionBuiltSuccessfully";

  private final TransMeta transMeta;
  private final SwitchCaseMeta switchCaseMeta;

  SwitchCaseSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                            JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    transMeta = stepMeta.getParentTransMeta();
    switchCaseMeta = MetaHelper.getTypedStepMeta( stepMeta, SwitchCaseMeta.class );


    LOG.logRowlevel( BaseMessages.getString( PKG, SWITCH_CASE_CONFIGURED ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, FIELD_NAME, switchCaseMeta.getFieldname() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, CASE_VALUE_TYPE, ValueMetaBase.getTypeDesc( switchCaseMeta.getCaseValueType() ) ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, IS_CONTAINS, switchCaseMeta.isContains() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, DEFAULT_TARGET, switchCaseMeta.getDefaultTargetStepname() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, STEP_NAME, stepMeta.getName() ) );

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( SwitchCaseSparkOperation::new, RowMappingFunction::new );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_OPERATION, getId() ) );

    Set<SparkOperation> expectedOutputs = subscriber.getExpectedOutputs();
    LOG.logRowlevel( BaseMessages.getString( PKG, EXPECTED_OUTPUTS_COUNT, expectedOutputs.size() ) );

    Dataset<Row> ds = subscriber.getDatasetInput().orElseGet( this::emptyDataset );
    LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_DATASET_RETRIEVED ) );

    Dataset<Row> remaining = ds;
    Map<String, List<String>> map = getMap();
    LOG.logRowlevel( BaseMessages.getString( PKG, CASE_MAPPINGS_GENERATED, map.size() ) );

    Column allCasesCriterion = null;

    for ( String key : map.keySet() ) {

      if ( !key.equals( switchCaseMeta.getDefaultTargetStepname() ) ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, PROCESSING_CASE, key, map.get( key ).size() ) );

        Column expression = buildExpression( switchCaseMeta.getFieldname(), map.get( key ) );
        Dataset<Row> resultDs = ds.filter( expression );
        allCasesCriterion = allCasesCriterion == null ? expression : allCasesCriterion.or( expression );
        addOutput( subscriber, expectedOutputs, key, resultDs );

        LOG.logRowlevel( BaseMessages.getString( PKG, CASE_OUTPUT_ADDED, key ) );
      }
    }

    if ( allCasesCriterion != null ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, FILTERING_REMAINING_ROWS ) );
      remaining = ds.filter( not( allCasesCriterion ) );
    } else {
      LOG.logRowlevel( BaseMessages.getString( PKG, NO_CASE_CRITERIA ) );
    }

    LOG.logRowlevel( BaseMessages.getString( PKG, ADDING_DEFAULT_CASE, switchCaseMeta.getDefaultTargetStepname() ) );

    // ... and output also the default case !
    addOutput( subscriber, expectedOutputs, switchCaseMeta.getDefaultTargetStepname(), remaining );
    LOG.logDebug( BaseMessages.getString( PKG, APPLY_COMPLETED, getId() ) );
  }

  /**
   * Method to convert the dataset to a RDD and assign it to the desired target operation.
   * Once operation is matched and assigned with the RDD, add it to subscriber.
   *
   * @param subscriber       the subscriber
   * @param targetOperations the expected outputs which consist in a list of target operations
   * @param targetName       the desired target operation name
   * @param resultDs         the dataset to be converted to RDD and sent to the target operation
   */
  private void addOutput( Subscriber subscriber, Set<SparkOperation> targetOperations, String targetName,
                          Dataset<Row> resultDs ) {

    LOG.logRowlevel( BaseMessages.getString( PKG, ADDING_OUTPUT, targetName ) );

    if ( resultDs != null ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MAPPING_PARTITIONS, targetName ) );

      Dataset outputDataset = resultDs.mapPartitions(
        new RowMappingFunction( operationUUID, switchCaseMeta.getParentStepMeta(), subscriber.getMetricsAccumulator() )
          .asMapPartitionsFunction( switchCaseMeta.getParentStepMeta().getStepID() ),
        Encoders.row( new StructTypeMapper( MetaHelper.getRowMeta( transMeta, operation.getId() ) ).schema() )
      );

      long matchedCount = targetOperations.stream()
        .filter(
          operation -> operation.getLogicalOperation().isPresent() && operation.getLogicalOperation().get().getId()
            .equals( targetName ) )
        .peek( output -> {
          subscriber.addDatasetOutput( output, outputDataset );
          LOG.logRowlevel( BaseMessages.getString( PKG, DATASET_OUTPUT_ADDED, targetName ) );
        } )
        .count();

      if ( matchedCount == 0 ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, NO_MATCHING_OPERATION, targetName ) );
      }
    } else {
      LOG.logRowlevel( BaseMessages.getString( PKG, RESULT_DATASET_NULL, targetName ) );
    }
  }

  /**
   * Method to convert a customized date string into a standard timestamp format used in the datasets.
   *
   * @param target     the target step information
   * @param dateFormat the date format which is used to parse
   * @return the converted date into a timestamp format
   */
  String convertDateToTimestamp( SwitchCaseTarget target, String dateFormat ) {

    LOG.logRowlevel( BaseMessages.getString( PKG, CONVERTING_DATE_TO_TIMESTAMP, target.caseValue, dateFormat ) );

    try {
      Timestamp timestamp = new Timestamp( new SimpleDateFormat( dateFormat ).parse( target.caseValue ).getTime() );
      String result = timestamp.toString().split( "\\." )[ 0 ];
      LOG.logRowlevel( BaseMessages.getString( PKG, DATE_CONVERTED_SUCCESSFULLY, result ) );
      return result;

    } catch ( ParseException e ) {
      LOG.logError( BaseMessages.getString( PKG, FAILED_TO_PARSE_DATE_VALUE, target.caseValue, dateFormat ), e );
      throw new SparkEngineException( e );
    }
  }

  /**
   * Method to return a map which groups all case values by its target steps.
   *
   * @return The map containing all case values grouped by target step
   */
  private Map<String, List<String>> getMap() {
    LOG.logRowlevel( BaseMessages.getString( PKG, BUILDING_CASE_VALUE_MAP ) );

    Map<String, List<String>> map = new HashMap<>();

    switchCaseMeta.getStepIOMeta().getTargetStreams().stream()
      .map( stream -> (SwitchCaseTarget) stream.getSubject() )
      .filter( Objects::nonNull )
      .forEach( target -> groupByCaseValues( map, target ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, CASE_VALUE_MAP_BUILT, map.size() ) );
    return map;
  }

  /**
   * Auxiliar method to group case values by its target steps
   *
   * @param map    the map to be updated with the grouping by of the case values
   * @param target the target operation
   */
  private void groupByCaseValues( Map<String, List<String>> map, SwitchCaseTarget target ) {

    String resultStepnameKey = target.caseTargetStepname;
    String caseValueType = ValueMetaBase.getTypeDesc( switchCaseMeta.getCaseValueType() );
    String caseValue = DATE.equals( caseValueType )
      ? convertDateToTimestamp( target, switchCaseMeta.getCaseValueFormat() ) : target.caseValue;
    LOG.logRowlevel( BaseMessages.getString( PKG, GROUPING_CASE_VALUE, caseValue, resultStepnameKey ) );

    if ( map.containsKey( resultStepnameKey ) ) {
      List<String> list = map.get( resultStepnameKey );
      list.add( caseValue );
    } else {
      List<String> list = new ArrayList<>();
      list.add( caseValue );
      map.put( resultStepnameKey, list );
    }
  }

  /**
   * Utility method to build a spark sql expression based on the field name
   *
   * @param fieldName  the field name to be used in the expression
   * @param caseValues the list of case values
   * @return the spark sql expression
   */
  Column buildExpression( String fieldName, List<String> caseValues ) {

    LOG.logRowlevel( BaseMessages.getString( PKG, BUILDING_EXPRESSION, fieldName, caseValues.size() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, EXPRESSION_MODE, ( switchCaseMeta.isContains() ? "contains" : "equals" ) ) );

    boolean isFirst = true;
    Column expression = null;

    for ( String value : caseValues ) {

      // an aux flag isFirst is used to distinguish the build mechanism between first sentence and all remaining ones
      // this is because after the first sentence, a specific concatenation must be used
      if ( isFirst ) {
        isFirst = false;
        expression = switchCaseMeta.isContains()
          ? col( fieldName ).contains( value ) : col( fieldName ).equalTo( value );
      } else {
        expression = switchCaseMeta.isContains()
          ? expression.or( col( fieldName ).contains( value ) ) : expression.or( col( fieldName ).equalTo( value ) );
      }
    }
    LOG.logRowlevel( BaseMessages.getString( PKG, EXPRESSION_BUILT_SUCCESSFULLY, fieldName ) );
    return expression;
  }

  @Override
  public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }
}
