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

package com.pentaho.di.engine.spark.impl.ops.groupby.model;

import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.ops.groupby.GroupBySparkOperation;
import com.pentaho.di.engine.spark.impl.ops.groupby.mapper.GroupByMetaDataMapper;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.junit.Before;
import org.junit.Test;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.groupby.GroupByMeta;

import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.when;

public class GroupByAelMetaValidatorTest extends BaseSparkTest {
  @Before
  public void beforeGroupBy() throws Exception {
    super.before();
    when( pluginRegistry.getOperationFactoryByStepId( "GroupBy" ) )
      .thenReturn( GroupBySparkOperation.factory() );
  }

  @Test
  public void testValidate() throws Exception {
    GroupByAelMeta groupByAelMeta = this.getGroupByAelMetaFromGroupBy( "simpleGroupBy.ktr" );

    // Run basic validation on the incoming Group By data
    GroupByAelMetaValidator
      .init( groupByAelMeta )
      .validate();

    // No errors thrown.  Validation successful
  }

  @Test
  public void testValidateAllRows() throws Exception {
    GroupByAelMeta groupByAelMeta = this.getGroupByAelMetaFromGroupBy( "simpleGroupByAllRows.ktr" );

    // Run basic validation on the incoming Group By data
    GroupByAelMetaValidator
      .init( groupByAelMeta )
      .validate();

    // No errors thrown.  Validation successful
  }

  @Test
  public void testValidateAllRowsLineNumbers() throws Exception {
    GroupByAelMeta groupByAelMeta = this.getGroupByAelMetaFromGroupBy( "simpleGroupByAllRowsLineNumbers.ktr" );

    // Run basic validation on the incoming Group By data
    GroupByAelMetaValidator
      .init( groupByAelMeta )
      .validate();

    // No errors thrown.  Validation successful
  }

  @Test
  public void testValidateAllRowsLineNumbersInvalidLineNumbers() throws Exception {
    GroupByAelMeta groupByAelMeta = this.getGroupByAelMetaFromGroupBy( "simpleGroupByAllRowsLineNumbers.ktr" );

    // The shouldAddLineNumbersToEachRow is set to true.  Set the lineNumbersFieldName to null.  This should fail
    // validation as Line Number field must be set if shouldAddLineNumbersToEachRow == true
    groupByAelMeta.setLineNumbersFieldName( null );

    // Run basic validation on the incoming Group By data
    assertThrows( RuntimeException.class, () ->
      GroupByAelMetaValidator
        .init( groupByAelMeta )
        .validate()
    );
  }

  @Test
  public void testValidateAllRowsLineNumbersInvalidGroupingFields() throws Exception {
    GroupByAelMeta groupByAelMeta = this.getGroupByAelMetaFromGroupBy( "simpleGroupByAllRowsLineNumbers.ktr" );

    groupByAelMeta.setGroupingFields( null );

    // Run basic validation on the incoming Group By data
    assertThrows( RuntimeException.class, () ->
      GroupByAelMetaValidator
        .init( groupByAelMeta )
        .validate()
    );
  }

  @Test
  public void testValidateAllRowsLineNumbersInvalidAggregateFields() throws Exception {
    GroupByAelMeta groupByAelMeta = this.getGroupByAelMetaFromGroupBy( "simpleGroupByAllRowsLineNumbers.ktr" );

    groupByAelMeta.setAggregateFields( null );

    // Run basic validation on the incoming Group By data
    assertThrows( RuntimeException.class, () ->
      GroupByAelMetaValidator
        .init( groupByAelMeta )
        .validate()
    );
  }

  @Test
  public void testValidateAllRowsLineNumbersInvalidAggregateFieldName() throws Exception {
    GroupByAelMeta groupByAelMeta = this.getGroupByAelMetaFromGroupBy( "simpleGroupByAllRowsLineNumbers.ktr" );

    groupByAelMeta.getAggregateFields().get( 0 ).getAggregateField().setFieldName( "invalid field name - spaces" );

    // Run basic validation on the incoming Group By data
    assertThrows( RuntimeException.class, () ->
      GroupByAelMetaValidator
        .init( groupByAelMeta )
        .validate()
    );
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
