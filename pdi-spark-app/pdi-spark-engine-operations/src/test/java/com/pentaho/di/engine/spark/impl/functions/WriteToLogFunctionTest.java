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

import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.engine.spark.spi.KettleRow;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.Const;
import org.pentaho.di.core.logging.LogLevel;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.writetolog.WriteToLogData;
import org.pentaho.di.trans.steps.writetolog.WriteToLogMeta;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class WriteToLogFunctionTest implements Serializable {

  private static final String STEP_NAME = "writeToLog";
  private static final Object[] VALUES = new Object[] { "Value1", "Value2", "Value3" };
  private static final String[] HEADER = new String[] { "Col1", "Col2", "Col3" };
  private static final String MESSAGE = "message";
  private static final String EXCEPTION_MESSAGE = "Can not find field [Col2] in the input stream!";
  private static final String RESULT_NOHEADER =
    Const.CR + "------------> Line ------------------------------" + Const.CR
      + "Value1" + Const.CR
      + "Value2" + Const.CR
      + "Value3" + Const.CR
      + Const.CR
      + "====================";

  private static final String RESULT_HEADER = Const.CR + "------------> Line ------------------------------" + Const.CR
    + "Col1 = Value1" + Const.CR
    + "Col2 = Value2" + Const.CR
    + "Col3 = Value3" + Const.CR
    + Const.CR
    + "====================";

  private static final String RESULT_MSG = Const.CR + "------------> Line ------------------------------" + Const.CR
    + "message" + Const.CR + Const.CR
    + "Col1 = Value1" + Const.CR
    + "Col2 = Value2" + Const.CR
    + "Col3 = Value3" + Const.CR
    + Const.CR
    + "====================";
  @Mock private MetricsAccumulator metricsAccumulator;
  @Mock private StepMeta stepMeta;
  @Mock private FunctionLogger operationLogger;
  private Row rowInput;
  @Mock private WriteToLogMeta writeToLogMeta;
  @Mock private WriteToLogData writeToLogData;
  @Mock private TransMeta transMeta;
  @Mock private RowMetaInterface rowMetaInterface;
  private WriteToLogFunction writeToLogFunction;

  @Before
  public void setUp() throws Exception {

    List<StructField> fields = new ArrayList<>();
    for ( String columnName : HEADER ) {
      fields.add( DataTypes.createStructField( columnName, DataTypes.StringType, true ) );
    }
    StructType structType = DataTypes.createStructType( fields );
    rowInput = new KettleRow( structType, VALUES );

    when( stepMeta.getName() ).thenReturn( STEP_NAME );
    when( stepMeta.getStepMetaInterface() ).thenReturn( writeToLogMeta );
    when( writeToLogMeta.getStepData() ).thenReturn( writeToLogData );
    when( stepMeta.getParentTransMeta() ).thenReturn( transMeta );
    when( transMeta.getStepFields( STEP_NAME ) ).thenReturn( rowMetaInterface );

    when( writeToLogMeta.getFieldName() ).thenReturn( HEADER );
    when( rowMetaInterface.getFieldNames() ).thenReturn( HEADER );
    when( rowMetaInterface.indexOfValue( HEADER[ 0 ] ) ).thenReturn( 0 );
    when( rowMetaInterface.indexOfValue( HEADER[ 1 ] ) ).thenReturn( 1 );
    when( rowMetaInterface.indexOfValue( HEADER[ 2 ] ) ).thenReturn( 2 );

    when( writeToLogMeta.getLogLevelByDesc() ).thenReturn( LogLevel.DEBUG );
    when( writeToLogMeta.getLogMessage() ).thenReturn( MESSAGE );

    when( metricsAccumulator.getRowIn() ).thenReturn( 1L );
    when( writeToLogMeta.isLimitRows() ).thenReturn( false );
    when( rowMetaInterface.getString( VALUES, 0 ) ).thenReturn( (String) VALUES[ 0 ] );
    when( rowMetaInterface.getString( VALUES, 1 ) ).thenReturn( (String) VALUES[ 1 ] );
    when( rowMetaInterface.getString( VALUES, 2 ) ).thenReturn( (String) VALUES[ 2 ] );

    writeToLogFunction = new WriteToLogFunction( null, stepMeta, metricsAccumulator, operationLogger );
  }

  @Test
  public void testInvalidColumn() throws Exception {
    when( rowMetaInterface.indexOfValue( HEADER[ 1 ] ) ).thenReturn( -1 );

    RuntimeException exception = assertThrows( RuntimeException.class, () -> writeToLogFunction.call( rowInput ) );
    assertEquals( EXCEPTION_MESSAGE, exception.getMessage() );
  }

  @Test
  public void testNoHeader() throws Exception {
    writeToLogFunction.call( rowInput );

    verify( metricsAccumulator, times( 1 ) ).addRowIn();
    verify( metricsAccumulator, times( 1 ) ).addRowOut();
    verify( operationLogger ).debug( RESULT_NOHEADER );
  }

  @Test
  public void testHeader() throws Exception {
    when( writeToLogMeta.isDisplayHeader() ).thenReturn( true );

    writeToLogFunction.call( rowInput );

    verify( metricsAccumulator, times( 1 ) ).addRowIn();
    verify( metricsAccumulator, times( 1 ) ).addRowOut();
    verify( operationLogger ).debug( RESULT_HEADER );
  }

  @Test
  public void testMessage() throws Exception {
    when( writeToLogMeta.isDisplayHeader() ).thenReturn( true );
    when( transMeta.environmentSubstitute( MESSAGE ) ).thenReturn( MESSAGE );

    writeToLogFunction.call( rowInput );

    verify( metricsAccumulator, times( 1 ) ).addRowIn();
    verify( metricsAccumulator, times( 1 ) ).addRowOut();
    verify( operationLogger ).debug( RESULT_MSG );
  }

  @Test
  public void testFieldNameNull() throws Exception {
    when( writeToLogMeta.getFieldName() ).thenReturn( null );
    when( rowMetaInterface.size() ).thenReturn( 3 );
    when( writeToLogMeta.isDisplayHeader() ).thenReturn( true );

    writeToLogFunction.call( rowInput );

    verify( metricsAccumulator, times( 1 ) ).addRowIn();
    verify( metricsAccumulator, times( 1 ) ).addRowOut();
    verify( operationLogger ).debug( RESULT_HEADER );
  }

  @Test
  public void testLimits() throws Exception {
    when( writeToLogMeta.isLimitRows() ).thenReturn( true );
    when( writeToLogMeta.getLimitRowsNumber() ).thenReturn( 1 );
    when( metricsAccumulator.getRowIn() ).thenReturn( 1L ).thenReturn( 2L );

    writeToLogFunction.call( rowInput );
    writeToLogFunction.call( rowInput );

    verify( metricsAccumulator, times( 2 ) ).addRowIn();
    verify( metricsAccumulator, times( 2 ) ).addRowOut();
    verify( operationLogger, times( 1 ) ).debug( any() );
  }

  @Test
  public void testDebugLevels() {

    Arrays.stream( LogLevel.values() ).forEach( level -> {
        when( writeToLogMeta.getLogLevelByDesc() ).thenReturn( level );
        try {
          writeToLogFunction = new WriteToLogFunction( null, stepMeta, metricsAccumulator, operationLogger );
          writeToLogFunction.call( rowInput );
        } catch ( Exception e ) {
          e.printStackTrace();
        }

        switch ( level ) {
          case ERROR:
            verify( operationLogger, times( 1 ) ).error( any() );
            break;
          case MINIMAL:
            verify( operationLogger, times( 1 ) ).minimal( any() );
            break;
          case BASIC:
            verify( operationLogger, times( 1 ) ).basic( any() );
            break;
          case DETAILED:
            verify( operationLogger, times( 1 ) ).detailed( any() );
            break;
          case DEBUG:
            verify( operationLogger, times( 1 ) ).debug( any() );
            break;
          case ROWLEVEL:
            verify( operationLogger, times( 1 ) ).trace( any() );
            break;
          case NOTHING:
          default:
            verify( operationLogger, never() ).error( any() );
            verify( operationLogger, never() ).minimal( any() );
            verify( operationLogger, never() ).basic( any() );
            verify( operationLogger, never() ).detailed( any() );
            verify( operationLogger, never() ).debug( any() );
            verify( operationLogger, never() ).trace( any() );
            break;
        }
      }
    );
  }
}

