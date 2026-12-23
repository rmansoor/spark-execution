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

package com.pentaho.di.engine.spark.impl.ops.groupby.mapper;

import com.pentaho.di.engine.spark.api.PentahoSparkField;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.ops.groupby.GroupBySparkOperation;
import com.pentaho.di.engine.spark.impl.ops.groupby.model.GroupByAelMeta;
import com.pentaho.di.engine.spark.impl.ops.groupby.model.GroupByAggregateField;
import com.pentaho.di.engine.spark.impl.ops.groupby.model.GroupByAggregationTypeEnum;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.junit.Before;
import org.junit.Test;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.groupby.GroupByMeta;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.when;

public class GroupByMetaDataMapperTest extends BaseSparkTest {
  @Before
  public void beforeGroupBy() throws Exception {
    super.before();
    when( pluginRegistry.getOperationFactoryByStepId( "GroupBy" ) )
      .thenReturn( GroupBySparkOperation.factory() );
  }

  @Test
  public void testFromPdiToAelGroupByMeta() throws Exception {
    GroupByAelMeta groupByAelMeta = this.getGroupByAelMetaFromGroupBy( "simpleGroupBy.ktr" );

    assertNotNull( groupByAelMeta );
    assertNotNull( groupByAelMeta.getGroupingFields() );
    assertNotNull( groupByAelMeta.getAggregateFields() );
    assertEquals( "Group by", groupByAelMeta.getStepName() );
    assertFalse( groupByAelMeta.getShouldIncludeAllRows() );
    assertFalse( groupByAelMeta.getShouldAddLineNumbersToEachRow() );
    assertFalse( groupByAelMeta.getShouldAlwaysReturnResultRow() );

    // Validate the Grouping Fields
    this.assertGroupingFields( groupByAelMeta );

    // Validate the aggregate Fields
    this.assertAggregateFields( groupByAelMeta );
  }

  @Test
  public void testFromPdiToAelGroupByMetaAllRows() throws Exception {
    GroupByAelMeta groupByAelMeta = this.getGroupByAelMetaFromGroupBy( "simpleGroupByAllRows.ktr" );

    assertNotNull( groupByAelMeta );
    assertNotNull( groupByAelMeta.getGroupingFields() );
    assertNotNull( groupByAelMeta.getAggregateFields() );
    assertEquals( "Group by", groupByAelMeta.getStepName() );
    assertTrue( groupByAelMeta.getShouldIncludeAllRows() );
    assertFalse( groupByAelMeta.getShouldAddLineNumbersToEachRow() );
    assertFalse( groupByAelMeta.getShouldAlwaysReturnResultRow() );

    // Validate the Grouping Fields
    this.assertGroupingFields( groupByAelMeta );

    // Validate the aggregate Fields
    this.assertAggregateFields( groupByAelMeta );
  }

  @Test
  public void testFromPdiToAelGroupByMetaAllRowsLineNumber() throws Exception {
    GroupByAelMeta groupByAelMeta = this.getGroupByAelMetaFromGroupBy( "simpleGroupByAllRowsLineNumbers.ktr" );

    assertNotNull( groupByAelMeta );
    assertNotNull( groupByAelMeta.getGroupingFields() );
    assertNotNull( groupByAelMeta.getAggregateFields() );
    assertEquals( "Group by", groupByAelMeta.getStepName() );
    assertTrue( groupByAelMeta.getShouldIncludeAllRows() );
    assertTrue( groupByAelMeta.getShouldAddLineNumbersToEachRow() );
    assertFalse( groupByAelMeta.getShouldAlwaysReturnResultRow() );

    // Validate the Grouping Fields
    this.assertGroupingFields( groupByAelMeta );

    // Validate the aggregate Fields
    this.assertAggregateFields( groupByAelMeta );

    // Since the AddLineNumbers value was set to true, the last aggregate field should be the hard-coded line numbers
    // field

    this.assertAggregateField( groupByAelMeta.getAggregateFields(),
      16,
      "lineNumber",
      null,
      ValueMetaInterface.TYPE_INTEGER,
      -1,
      "long",
      null,
      GroupByAggregationTypeEnum.TYPE_GROUP_ROW_NUMBER,
      null );
  }

  protected void assertGroupingFields( GroupByAelMeta groupByAelMeta ) {
    this
      .assertGroupField( groupByAelMeta.getGroupingFields(), 0, "category", ValueMetaInterface.TYPE_STRING, "string" );
  }

  protected void assertGroupField( List<PentahoSparkField> groupingFields, int index, String fieldName,
                                   int pentahoFiledType, String sparkSqlDataTypeName ) {
    assertTrue( groupingFields.size() > index );

    PentahoSparkField groupingField = groupingFields.get( index );

    assertEquals( fieldName, groupingField.getFieldName() );
    assertEquals( fieldName, groupingField.getPentahoField().getName() );
    assertEquals( pentahoFiledType, groupingField.getPentahoField().getType() );
    assertEquals( fieldName, groupingField.getSparkSqlColumn().toString() );
    assertEquals( sparkSqlDataTypeName, groupingField.getSparkSqlDataType().typeName() );
  }

  protected void assertAggregateFields( GroupByAelMeta groupByAelMeta ) {
    this.assertAggregateField( groupByAelMeta.getAggregateFields(),
      0,
      "sumVotes",
      "votes",
      ValueMetaInterface.TYPE_INTEGER,
      ValueMetaInterface.TYPE_INTEGER,
      "long",
      "long",
      GroupByAggregationTypeEnum.TYPE_GROUP_SUM,
      null );

    this.assertAggregateField( groupByAelMeta.getAggregateFields(),
      3,
      "perc10Votes",
      "votes",
      ValueMetaInterface.TYPE_NUMBER,
      ValueMetaInterface.TYPE_INTEGER,
      "double",
      "long",
      GroupByAggregationTypeEnum.TYPE_GROUP_PERCENTILE,
      "0.1" );

    this.assertAggregateField( groupByAelMeta.getAggregateFields(),
      5,
      "minVotes",
      "votes",
      ValueMetaInterface.TYPE_INTEGER,
      ValueMetaInterface.TYPE_INTEGER,
      "long",
      "long",
      GroupByAggregationTypeEnum.TYPE_GROUP_MIN,
      null );
  }

  protected void assertAggregateField( List<GroupByAggregateField> aggregateFields,
                                       int index,
                                       String aggregateFieldName,
                                       String subjectFieldName,
                                       int aggregatePentahoFieldType,
                                       int subjectPentahoFieldType,
                                       String aggregateSparkSqlDataTypeName,
                                       String subjectSparkSqlDataTypeName,
                                       GroupByAggregationTypeEnum aggregationType,
                                       String aggregateValue ) {
    assertTrue( aggregateFields.size() > index );

    GroupByAggregateField aggregateField = aggregateFields.get( index );

    // Validate Aggregate Field
    assertEquals( aggregateFieldName, aggregateField.getAggregateField().getFieldName() );
    assertEquals( aggregateFieldName, aggregateField.getAggregateField().getPentahoField().getName() );
    assertEquals( aggregatePentahoFieldType, aggregateField.getAggregateField().getPentahoField().getType() );
    assertEquals( aggregateFieldName, aggregateField.getAggregateField().getSparkSqlColumn().toString() );
    assertEquals( aggregateSparkSqlDataTypeName,
      aggregateField.getAggregateField().getSparkSqlDataType().typeName() );

    assertEquals( aggregationType, aggregateField.getAggregateType() );
    assertEquals( aggregateValue, aggregateField.getAggregateFieldConfgValue() );

    if ( subjectFieldName == null ) {
      return;
    }

    // Validate Subject Field
    assertEquals( subjectFieldName, aggregateField.getSubjectField().getFieldName() );
    assertEquals( subjectFieldName, aggregateField.getSubjectField().getPentahoField().getName() );
    assertEquals( subjectPentahoFieldType, aggregateField.getSubjectField().getPentahoField().getType() );
    assertEquals( subjectFieldName, aggregateField.getSubjectField().getSparkSqlColumn().toString() );
    assertEquals( subjectSparkSqlDataTypeName, aggregateField.getSubjectField().getSparkSqlDataType().typeName() );
  }

  protected GroupByAelMeta getGroupByAelMetaFromGroupBy( String ktrFile ) throws Exception {
    TransMeta transMeta = getTransMeta( ktrFile );
    Transformation transformation = TransMetaConverter.convert( transMeta );

    String stepId = "Group by";

    StepMeta stepMeta = transMeta.findStep( stepId );

    GroupByMeta groupByMeta = MetaHelper.getTypedStepMeta( stepMeta, GroupByMeta.class );

    RowMetaInterface inRowMeta =
      MetaHelper.getPrevStepFields( MetaHelper.getTransMeta( transformation, null ), stepId );
    RowMetaInterface outRowMeta = MetaHelper.getRowMeta( MetaHelper.getTransMeta( transformation, null ), stepId );

    return GroupByMetaDataMapper
      .fromPdiToAelGroupByMeta( groupByMeta, inRowMeta, outRowMeta );
  }
}
