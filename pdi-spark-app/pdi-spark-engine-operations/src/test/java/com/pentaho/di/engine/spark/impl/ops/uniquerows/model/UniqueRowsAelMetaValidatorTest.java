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

package com.pentaho.di.engine.spark.impl.ops.uniquerows.model;

import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.ops.uniquerows.UniqueRowsSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.uniquerows.mapper.UniqueRowsMetaDataMapper;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.junit.Before;
import org.junit.Test;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.uniquerows.UniqueRowsMeta;

import java.util.HashSet;
import java.util.Set;

import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class UniqueRowsAelMetaValidatorTest extends BaseSparkTest {
  @Before
  public void before() throws Exception {
    super.before();
    when( pluginRegistry.getOperationFactoryByStepId( "Unique" ) )
      .thenReturn( UniqueRowsSparkOperation.factory() );
  }

  @Test
  public void testValidate() throws Exception {
    UniqueRowsAelMeta uniqueRowsAelMeta = this.getUniqueRowsAelMetaFromUniqeRowsMeta( "simpleUniqueRows.ktr" );
    Set<SparkOperation> expectedOutputs = this.createOutputList( 1 );
    Set<SparkOperation> expectedErrorOutputs = this.createOutputList( 0 );

    // Run basic validation on the incoming Group By data
    UniqueRowsAelMetaValidator
      .init( uniqueRowsAelMeta, expectedOutputs, expectedErrorOutputs )
      .validate();

    // No errors thrown.  Validation successful
  }

  @Test
  public void testValidateNoCounterField() throws Exception {
    UniqueRowsAelMeta uniqueRowsAelMeta = this.getUniqueRowsAelMetaFromUniqeRowsMeta( "simpleUniqueRows.ktr" );
    Set<SparkOperation> expectedOutputs = this.createOutputList( 1 );
    Set<SparkOperation> expectedErrorOutputs = this.createOutputList( 0 );

    uniqueRowsAelMeta.setAddCounterToOputut( true );
    uniqueRowsAelMeta.setCounterField( null );

    // Run basic validation on the incoming Group By data
    assertThrows( RuntimeException.class, () ->
      UniqueRowsAelMetaValidator
        .init( uniqueRowsAelMeta, expectedOutputs, expectedErrorOutputs )
        .validate()
    );
  }

  // Making the handling of the null DuplicateRowErrorDescription match Kettle where
  // the null is converted to a "null" string makes this test nolonger throw an exception.
  @Test
  public void testValidateNoErrorDescription() throws Exception {
    UniqueRowsAelMeta uniqueRowsAelMeta = this.getUniqueRowsAelMetaFromUniqeRowsMeta( "simpleUniqueRows.ktr" );
    Set<SparkOperation> expectedOutputs = this.createOutputList( 1 );
    Set<SparkOperation> expectedErrorOutputs = this.createOutputList( 1 );

    uniqueRowsAelMeta.setRedirectDuplicateRow( true );
    // At this point UniqueRowsAelMeta has converted null to "null"
    uniqueRowsAelMeta.setDuplicateRowErrorDescription( "null" );
    uniqueRowsAelMeta.setCounterField( "CNT" );
    uniqueRowsAelMeta.setAddCounterToOputut( true );

    // Run basic validation on the incoming Group By data
    UniqueRowsAelMetaValidator
      .init( uniqueRowsAelMeta, expectedOutputs, expectedErrorOutputs )
      .validate();
  }

  @Test()
  public void testValidateNoErrorHop() throws Exception {
    UniqueRowsAelMeta uniqueRowsAelMeta = this.getUniqueRowsAelMetaFromUniqeRowsMeta( "simpleUniqueRows.ktr" );
    Set<SparkOperation> expectedOutputs = this.createOutputList( 1 );
    Set<SparkOperation> expectedErrorOutputs = this.createOutputList( 0 );

    uniqueRowsAelMeta.setRedirectDuplicateRow( true );
    uniqueRowsAelMeta.setDuplicateRowErrorDescription( "error" );

    // Run basic validation on the incoming Group By data
    UniqueRowsAelMetaValidator
      .init( uniqueRowsAelMeta, expectedOutputs, expectedErrorOutputs )
      .validate();
  }

  @Test()
  public void testValidateErrorHopNoRedirect() throws Exception {
    UniqueRowsAelMeta uniqueRowsAelMeta = this.getUniqueRowsAelMetaFromUniqeRowsMeta( "simpleUniqueRows.ktr" );
    Set<SparkOperation> expectedOutputs = this.createOutputList( 1 );
    Set<SparkOperation> expectedErrorOutputs = this.createOutputList( 1 );

    uniqueRowsAelMeta.setRedirectDuplicateRow( false );
    uniqueRowsAelMeta.setDuplicateRowErrorDescription( "error" );

    // Run basic validation on the incoming Group By data
    UniqueRowsAelMetaValidator
      .init( uniqueRowsAelMeta, expectedOutputs, expectedErrorOutputs )
      .validate();
  }

  @Test()
  public void testValidateMultipleErrorHops() throws Exception {
    UniqueRowsAelMeta uniqueRowsAelMeta = this.getUniqueRowsAelMetaFromUniqeRowsMeta( "simpleUniqueRows.ktr" );
    Set<SparkOperation> expectedOutputs = this.createOutputList( 1 );
    Set<SparkOperation> expectedErrorOutputs = this.createOutputList( 2 );

    uniqueRowsAelMeta.setRedirectDuplicateRow( true );
    uniqueRowsAelMeta.setDuplicateRowErrorDescription( "error" );

    // Run basic validation on the incoming Group By data
    UniqueRowsAelMetaValidator
      .init( uniqueRowsAelMeta, expectedOutputs, expectedErrorOutputs )
      .validate();
  }

  protected UniqueRowsAelMeta getUniqueRowsAelMetaFromUniqeRowsMeta( String ktrFile ) throws Exception {

    TransMeta transMeta = getTransMeta( ktrFile );
    Transformation transformation = TransMetaConverter.convert( transMeta );

    String stepId = "Unique rows";

    StepMeta stepMeta = transMeta.findStep( stepId );

    UniqueRowsMeta uniqueRowsMeta = MetaHelper.getTypedStepMeta( stepMeta, UniqueRowsMeta.class );

    RowMetaInterface inRowMeta =
      MetaHelper.getPrevStepFields( MetaHelper.getTransMeta( transformation, null ), stepId );
    RowMetaInterface outRowMeta = MetaHelper.getRowMeta( MetaHelper.getTransMeta( transformation, null ), stepId );

    return UniqueRowsMetaDataMapper
      .fromPdiToAelUniqueRowsMeta( uniqueRowsMeta, inRowMeta, outRowMeta );
  }

  protected Set<SparkOperation> createOutputList( int numOfOutputs ) {
    Set<SparkOperation> opList = new HashSet<>();

    if ( numOfOutputs <= 0 ) {
      return opList;
    }

    for ( int i = 0; i < numOfOutputs; i++ ) {
      SparkOperation sparkOp = mock( SparkOperation.class );
      opList.add( sparkOp );
    }

    return opList;
  }
}
