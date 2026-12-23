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

package com.pentaho.di.engine.spark.impl.functions;

import com.pentaho.di.engine.spark.api.SparkMapFunctionException;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.trans.steps.textfileoutput.TextFileOutputMetaForTesting;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.textfileoutput.TextFileField;
import org.pentaho.di.trans.steps.textfileoutput.TextFileOutputData;

import java.util.Iterator;
import java.util.UUID;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.core.Is.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class FileOutputContentFunctionTest extends BaseSparkTest {
  private static final String OPERATION_UUID = UUID.randomUUID().toString();
  private static final TextFileField stringField =
    new TextFileField( "stringField", ValueMetaInterface.TYPE_STRING, "", 10, 20, "", "", "", "" );
  private static final TextFileField badStringField =
    new TextFileField( "badStringField", ValueMetaInterface.TYPE_STRING, "", 10, 20, "", "", "", "" );
  private static final TextFileField intField =
    new TextFileField( "intField", ValueMetaInterface.TYPE_INTEGER, "", 10, 20, "", "", "", "" );
  private static final TextFileField booleanField =
    new TextFileField( "booleanField", ValueMetaInterface.TYPE_BOOLEAN, "", 0, 0, "", "", "", "" );
  FileOutputContentFunction fileOutputContentFunction;
  TextFileOutputMetaForTesting outputMeta;

  @Mock TransMeta transMeta;
  @Mock MetricsAccumulator metricsAccumulator;
  @Mock FunctionLogger transLogger;
  @Mock FunctionLogger operationLogger;

  @Before
  public void before() throws Exception {
    super.before();
    outputMeta = new TextFileOutputMetaForTesting();
    TextFileOutputData outputData = (TextFileOutputData) outputMeta.getStepData();
    outputData.outputRowMeta = getTestRowMeta();
    StepMeta stepMeta = new StepMeta( "step", outputMeta );
    stepMeta.setParentTransMeta( transMeta );
    when( transMeta.findStep( "step" ) ).thenReturn( stepMeta );
    when( transMeta.getStepFields( "step" ) ).thenReturn( getTestRowMeta() );
    when( transMeta.listVariables() ).thenReturn( new String[ 0 ] );
    fileOutputContentFunction =
      new FileOutputContentFunction( OPERATION_UUID, stepMeta, metricsAccumulator, transLogger, operationLogger );
  }

  @Test
  public void testOutputOneStringColumn() {
    outputMeta.setOutputFields( new TextFileField[] { stringField } );
    outputMeta.initForTesting();
    Iterator<String> result = fileOutputContentFunction.call( getTestRows().iterator() );
    assertThat( result.next(), is( "foo       " ) );
    assertThat( result.next(), is( "bar       " ) );
    assertFalse( result.hasNext() );
  }

  @Test
  public void testOutputTwoColumns() {
    outputMeta.setOutputFields( new TextFileField[] { stringField, intField } );
    outputMeta.initForTesting();
    outputMeta.setSeparator( ";" );
    Iterator<String> result = fileOutputContentFunction.call( getTestRows().iterator() );
    assertThat( result.next(), is( "foo       ;123" ) );
    assertThat( result.next(), is( "bar       ;321" ) );
    assertFalse( result.hasNext() );
  }

  @Test
  public void testOutputThreeColumns() {
    outputMeta.setOutputFields( new TextFileField[] { stringField, booleanField, intField } );
    outputMeta.initForTesting();
    outputMeta.setSeparator( "," );
    outputMeta.setEnclosureForced( true );
    outputMeta.setEnclosure( "`" );
    Iterator<String> result = fileOutputContentFunction.call( getTestRows().iterator() );
    assertThat( result.next(), is( "`foo       `,`Y`,`123`" ) );
    assertThat( result.next(), is( "`bar       `,`N`,`321`" ) );
    assertFalse( result.hasNext() );
  }

  @Test
  public void testOutputTwoColumnsBad() {
    outputMeta.setOutputFields( new TextFileField[] { badStringField, intField } );
    outputMeta.initForTesting();
    outputMeta.setSeparator( ";" );

    try {
      Iterator<String> iterator = fileOutputContentFunction.call( getTestRows().iterator() );
      while ( iterator.hasNext() ) {
        iterator.next();
      }
      fail( "Should throw and exception" );
    } catch ( SparkMapFunctionException e ) {
      assertEquals( OPERATION_UUID, e.getUuid() );
      assertThat( e.getMessage(), containsString( OPERATION_UUID ) );
      assertThat( e.getCause(), instanceOf( RuntimeException.class ) );
      assertThat( e.getCause().getMessage(), is( "Field [badStringField] could not be found in the input stream!" ) );
    }
  }
}
