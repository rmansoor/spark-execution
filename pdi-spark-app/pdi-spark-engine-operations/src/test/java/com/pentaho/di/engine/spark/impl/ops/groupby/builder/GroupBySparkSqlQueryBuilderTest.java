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

package com.pentaho.di.engine.spark.impl.ops.groupby.builder;

import com.pentaho.di.engine.spark.api.PentahoSparkField;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.exception.SparkOperationException;
import com.pentaho.di.engine.spark.impl.ops.groupby.GroupBySparkOperation;
import com.pentaho.di.engine.spark.impl.ops.groupby.mapper.GroupByMetaDataMapper;
import com.pentaho.di.engine.spark.impl.ops.groupby.model.GroupByAelMeta;
import com.pentaho.di.engine.spark.impl.ops.groupby.model.GroupByAggregateField;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.junit.Test;
import org.junit.After;
import org.junit.Before;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.groupby.GroupByMeta;

import java.util.Collections;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.when;

public class GroupBySparkSqlQueryBuilderTest extends BaseSparkTest {
  private static final String TABLE_NAME_GROUP_BY = "groupByStepData";

  @Before
  public void beforeGroupBy() throws Exception {
    super.before();
    when( pluginRegistry.getOperationFactoryByStepId( "GroupBy" ) )
      .thenReturn( GroupBySparkOperation.factory() );
  }

  private void testFromPdiToAelGroupByMetaBase( String ktrFile, boolean includeAllRows ) throws Exception {
    GroupByAelMeta groupByAelMeta = this.getGroupByAelMetaFromGroupBy( ktrFile );

    String sqlQuery = GroupBySparkSqlQueryBuilder
      .init( groupByAelMeta, TABLE_NAME_GROUP_BY )
      .buildGroupBySparkSqlQuery();

    String[] sqlLInes = sqlQuery.split( "\n" );

    for ( int i = 0; i < groupByAelMeta.getAggregateFields().size(); i++ ) {
      this.assertSqlLineAggregate( sqlLInes, groupByAelMeta.getGroupingFields(),
        groupByAelMeta.getAggregateFields().get( i ), i + 2, includeAllRows );
    }
  }

  @Test
  public void testFromPdiToAelGroupByMeta() throws Exception {
    testFromPdiToAelGroupByMetaBase( "simpleGroupBy.ktr", false );
  }

  @Test
  public void testFromPdiToAelGroupByMetaAllRows() throws Exception {
    testFromPdiToAelGroupByMetaBase( "simpleGroupByAllRows.ktr", true );
  }

  @Test
  public void testFromPdiToAelGroupByMetaAllRowsLineNumber() throws Exception {
    testFromPdiToAelGroupByMetaBase( "simpleGroupByAllRowsLineNumbers.ktr", true );
  }

  @Test
  public void includeAllRowsOptionHasAGroupField() throws Exception {
    GroupByAelMeta meta = this.getGroupByAelMetaFromGroupBy( "simpleGroupByAllRows.ktr" );
    meta.setGroupingFields( Collections.emptyList() );
    try {
      GroupBySparkSqlQueryBuilder
        .init( meta, TABLE_NAME_GROUP_BY )
        .buildGroupBySparkSqlQuery();
      fail( "Exception expected if Include all rows option is selected and no group field was set" );
    } catch ( SparkOperationException e ) {
      assertEquals( BaseMessages.getString(
          GroupBySparkSqlQueryBuilder.class, "GroupBySparkSqlQueryBuilder.IncludeAllRows.GroupFieldNotProvided" ),
        e.getMessage() );
    }
  }

  @After
  public void tearDown() throws Exception {
    super.tearDownContext();
  }

  protected void assertSqlLineAggregate( String[] sqlLines,
                                         List<PentahoSparkField> groupingFields,
                                         GroupByAggregateField aggregateField,
                                         int sqlLineArrIndex,
                                         boolean includeAllRows ) {
    assertTrue( sqlLines.length > sqlLineArrIndex );

    String sqlLine = sqlLines[ sqlLineArrIndex ];

    assertTrue( sqlLine.contains( aggregateField.getAggregateField().getFieldName() ) );

    if ( aggregateField.getSubjectField() != null
      && aggregateField.getAggregateType().getSqlAggFunctionNumOfParameters() > 0
      && !aggregateField.getAggregateType().getDoesSqlAggOperateOnAllColumns() ) {
      assertTrue( "Validation failed for sqlLine#  " + sqlLineArrIndex + ".  "
        + "SQL Does not contain subject fieldName:  '" + aggregateField.getSubjectField().getFieldName() + "'.  "
        + "SQL Line:  '" + sqlLine + "'", sqlLine.contains( aggregateField.getSubjectField().getFieldName() ) );
    }

    assertTrue( sqlLine.contains( aggregateField.getAggregateType().getSqlAggFunctionName() ) );
    assertTrue( sqlLine.contains( aggregateField.getAggregateField().getSparkSqlDataType().typeName() ) );

    if ( includeAllRows ) {
      // if include all rows, then all grouping field names should be in the sql window function expression
      groupingFields.forEach( groupingField -> assertTrue( sqlLine.contains( groupingField.getFieldName() ) ) );

      assertTrue( sqlLine.contains( "PARTITION BY" ) );
      assertTrue( sqlLine.contains( "ORDER BY" ) );
      assertTrue( sqlLine.contains( "OVER" ) );
    }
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
