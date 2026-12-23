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
import com.pentaho.di.engine.spark.SystemManager;
import com.pentaho.di.engine.spark.api.Field;
import com.pentaho.di.engine.spark.api.IFormatDataTypeProvider;
import com.pentaho.di.engine.spark.api.SparkDataType;
import com.pentaho.di.engine.spark.api.SparkOperationFactoryPluginRegistry;
import com.pentaho.di.engine.spark.api.TypeMapper;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.test.PdiSparkEngineOpsTestUtil;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.spi.RowUtil;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.FunctionConfigUtil;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.hamcrest.core.StringContains;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.value.ValueMetaBase;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.trans.TransMeta;

import java.io.IOException;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.GregorianCalendar;
import java.util.List;
import java.util.stream.Collectors;

import static com.pentaho.di.engine.spark.api.Field.FieldBuilder.builder;
import static com.pentaho.di.engine.spark.impl.ops.FormatInputOutputOperationTest.TestField.of;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.closeTo;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.when;

/**
 * Test Compatibility KIt (TCK) for round trip testing.  AvroInputOutputTest each extend so that the same set
 * of IO tests can be done for each.
 **/
@RunWith( MockitoJUnitRunner.class )
public abstract class FormatInputOutputOperationTest {
  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();
  @Mock protected ExecutionContext executionContext;
  @Mock protected SparkOperationFactoryPluginRegistry pluginRegistry;
  @Mock protected TransMeta transMeta;
  @Mock protected Operation operation;
  protected String outputStepName = "ParquetOutput";
  protected String inputStepName = "ParquetInput";
  protected Field[] stringNotNullable; //This and following 3 fields overriden in super class
  protected Field[] dateNotNullable;
  protected Field[] intNotNullable;
  protected IFormatDataTypeProvider iFormatDataTypeProvider;
  protected SparkSession sparkSession;
  protected static JavaSparkContext javaSparkContext;
  protected SparkOperationFactory outputFactory = ParquetOutputSparkOperation.factory();
  protected SparkOperationFactory inputFactory = ParquetInputSparkOperation.factory();
  //The interface used to supply datatype information for the datatype being tested.
  MetricsAccumulator metricsAccum;
  @Mock private SystemManager systemManager;

  private static SparkConf conf() {
    return new SparkConf().setMaster( "local" )
      .set( "spark.driver.host", "localhost" )
      .setAppName( ParquetOutputSparkOperation.class.getName() );
  }

  @After public final void tearDownContext() throws Exception {
    PdiSparkEngineOpsTestUtil.close( sparkSession, javaSparkContext );
    sparkSession = null;
    javaSparkContext = null;
  }

  /**
   * Setup input and output field for a default value test
   *
   * @param fieldName    field name
   * @param pdiType      the ValueMetaInterface type of the input field
   * @param formatType   the format type of the output field ( eg. an AvroSpec.DataType for avro )
   * @param defaultValue the default value for this field
   * @param dateFormat   the default date format or null if not applicable
   * @return
   */
  protected Field[] notNullable( String fieldName, int pdiType, int formatType, String defaultValue,
                                 SimpleDateFormat dateFormat ) {
    return new Field[] {
      // The input field
      builder()
        .name( fieldName )
        .type( pdiType )
        .nullable( true )
        .dateFormat( dateFormat )
        .ifNull( defaultValue )
        .build(),
      // The output field
      builder()
        .name( fieldName )
        .type( formatType )
        .nullable( false )
        .dateFormat( dateFormat )
        .ifNull( defaultValue )
        .build()
    };
  }

  @Before public void before() throws Exception {
    KettleEnvironment.init();
    FunctionConfigUtil.systemManager = systemManager;
    when( systemManager.getOperationFactoryPluginRegistry() ).thenReturn( pluginRegistry );

    doReturn( outputFactory ).when( pluginRegistry ).getOperationFactoryByStepId( outputStepName );
    lenient().doReturn( inputFactory ).when( pluginRegistry ).getOperationFactoryByStepId( inputStepName );

    when( transMeta.environmentSubstitute( any( String.class ) ) ).thenAnswer(
      ( invocation ) -> invocation.getArguments()[ 0 ] );

    lenient().when( transMeta.listVariables() ).thenReturn( new String[] {} );

    sparkSession = PdiSparkEngineOpsTestUtil.configureWithDefaults( SparkSession.builder() )
        .appName( this.getClass().getSimpleName() )
      .getOrCreate();
    javaSparkContext = new JavaSparkContext( sparkSession.sparkContext() );
    metricsAccum = new MetricsAccumulator( javaSparkContext, "test" );

  }

  @Test
  public void simpleStringInput() throws Exception {
    typeTest(
      pdiFields( of( "name", "string" ) ),
      fileFormatFields( of( "name", "string" ) ),
      data( new Object[][] { { "foobar" } } ) );
  }

  @Test
  public void testMoreFieldsInInputThanOutput() throws Exception {
    typeTest(
      pdiFields( of( "intfield", "integer" ), of( "name", "string" ) ),
      fileFormatFields( of( "name", "string" ) ),
      data( new Object[][] {
        { 123L, "val1" },
        { 321L, "val2" }
      } ) );
  }

  @Test
  public void testLessFieldsInInputThanOutput() throws Exception {
    typeTest(
      pdiFields( of( "omitme", "string" ), of( "name", "string" ) ),
      fileFormatFields( of( "omitme", "string" ), of( "name", "string" ) ),
      data( new Object[][] {
        { "str1", "val1" },
        { "str2", "val2" }
      } ),
      data( new Object[][] {
        { "val1" },
        { "val2" }
      } ),
      new String[] { "omitme" } );
  }

  @Test
  public void renamedFields() throws Exception {
    typeTest(
      pdiFields( of( "intfield", "integer" ), of( "name", "string" ) ),
      fileFormatFields( of( "name", "OutputPathDifferentFromName", "string" ) ),
      data( new Object[][] {
        { 123L, "val1" },
        { 321L, "val2" }
      } ) );
  }

  @Test
  public void renamedFieldsWithConflict() throws Exception {
    // The output path of for the String field matches the input name of the integer field.
    typeTest(
      pdiFields( of( "nameOfDifferentField", "integer" ), of( "name", "string" ) ),
      fileFormatFields( of( "name", "nameOfDifferentField", "string" ) ),
      data( new Object[][] {
        { 123L, "val1" },
        { 321L, "val2" }
      } ) );
  }

  @Test
  public void rearrangedFields()
    throws Exception {
    typeTest(
      pdiFields( of( "intfield", "integer" ), of( "name", "string" ), of( "inet", "Internet Address" ) ),
      fileFormatFields( of( "inet", "string" ), of( "name", "string" ) ),
      data( new Object[][] {
        { 123L, "val1", new byte[] { 127, 0, 0, 1 } },
        { 321L, "val2", new byte[] { 127, 0, 0, 1 } }
      } ) );
  }

  @Test
  public void testNumberAndBoolean() throws Exception {
    typeTest(
      pdiFields( of( "strField", "String" ), of( "dField", "Number" ),
        of( "Boolean", "Boolean" ) ),
      fileFormatFields( of( "dField", "DOUBLE" ), of( "Boolean", "boolean" ) ),
      data( new Object[][] { { "stringVal", 101.101, true } } ) );
  }

  @Test
  abstract void testDateAndTimestamp() throws Exception;

  @Test
  public void typeNotPresent() {
    try {
      typeTest(
        pdiFields( of( "unknownType", "-" ) ),
        fileFormatFields( of( "unknownType", "-" ) ),
        data( new Object[][] { { "unknown val" } } )
      );
      fail( "Expected exception." );
    } catch ( Exception e ) {
      assertThat( e.getMessage(), StringContains.containsString( "No enum constant" ) );
    }
  }

  @Test
  public void testBignumberMappedToDecimal() throws Exception {
    typeTest(
      pdiFields( of( "bigNum", "BigNumber" ) ),
      fileFormatFields( of( "bigNum", "BigNumber" ) ),
      data( new Object[][] { { new BigDecimal( 101.101 ) } } )
    );
  }

  @Test
  public void testBigNumberConversionToString() throws Exception {
    typeTest(
      pdiFields( of( "bigNumToString", "BigNumber" ) ),
      fileFormatFields( of( "bigNumToString", "STRING" ) ),
      data( new Object[][] { { new BigDecimal( 101.11 ) } } ),
      data( new Object[][] { { "101.1100" } } ),
      pdiFields( of( "bigNumToString", "string" ) )
    );
  }

  @Test
  public void testIntegerConversionToString() throws Exception {
    typeTest(
      pdiFields( of( "integerToString", "integer" ) ),
      fileFormatFields( of( "integerToString", "STRING" ) ),
      data( new Object[][] { { 123456L } } ),
      data( new Object[][] { { "123456" } } ),
      pdiFields( of( "integerToString", "string" ) )
    );
  }

  @Test
  public void testIntegerConversionToInteger() throws Exception {
    //This really is a conversion because pdi integers are long and the
    // format integer is a true integer
    typeTest(
      pdiFields( of( "integerToInteger", "integer" ) ),
      fileFormatFields( of( "integerToInteger", "integer" ) ),
      data( new Object[][] { { 123456L } } ),
      data( new Object[][] { { 123456L } } ),
      pdiFields( of( "integerToInteger", "integer" ) )
    );
  }

  @Test
  public void testIntegerConversionToFloat() throws Exception {
    //This really is a conversion because pdi integers are long and the
    // format integer is a true integer
    typeTest(
      pdiFields( of( "integerToInteger", "integer" ) ),
      fileFormatFields( of( "integerToInteger", "float" ) ),
      data( new Object[][] { { 123456L } } ),
      data( new Object[][] { { 123456.0 } } ),
      pdiFields( of( "integerToInteger", "Number" ) )
    );
  }

  @Test
  public void testIntegerConversionToDouble() throws Exception {
    typeTest(
      pdiFields( of( "integerToDouble", "integer" ) ),
      fileFormatFields( of( "integerToDouble", "Double" ) ),
      data( new Object[][] { { 1234L } } ),
      data( new Object[][] { { 1234.0D } } ),
      pdiFields( of( "integerToDouble", "Number" ) )
    );
  }

  @Test
  public void testDateConversionToString() throws Exception {
    Calendar calendar = new GregorianCalendar( 1970, 0, 1 );
    Timestamp date = new Timestamp( calendar.getTime().getTime() );

    typeTest(
      pdiFields( of( "dateToString", "date" ) ),
      fileFormatFields( of( "dateToString", "string" ) ),
      data( new Object[][] { { date } } ),
      data( new Object[][] { { "1/1/70 12:00 AM" } } ),
      pdiFields( of( "dateToString", "string" ) )
    );
  }

  @Test
  public void testNumberConversionToFloat() throws Exception {
    typeTest(
      pdiFields( of( "numberToDouble", "number" ) ),
      fileFormatFields( of( "numberToDouble", "Float" ) ),
      data( new Object[][] { { 1234.0D } } ),
      data( new Object[][] { { 1234.0D } } ),
      pdiFields( of( "numberToDouble", "Number" ) )
    );
  }

  @Test
  public void testBooleanConversionToString() throws Exception {
    typeTest(
      pdiFields( of( "booleanToString", "boolean" ) ),
      fileFormatFields( of( "booleanToString", "string" ) ),
      data( new Object[][] { { true } } ),
      data( new Object[][] { { "true" } } ),
      pdiFields( of( "booleanToString", "string" ) )
    );
  }

  @Test
  public void testIfNullStringVal() throws Exception {
    typeTest( ImmutableList.of( stringNotNullable[ 0 ] ),
      ImmutableList.of( stringNotNullable[ 1 ] ),
      data( new Object[ 1 ][ 1 ] ),  // NULL value passed in
      data( new Object[][] { { "DefaultValue" } } ) ); // expected "DefaultValue"
  }

  @Test
  public void testIfNullAssorted() throws Exception {
    Timestamp expectedTestDate = null;
    try {
      expectedTestDate = new Timestamp(
        dateNotNullable[ 0 ].getDateFormat().parse( dateNotNullable[ 0 ].getIfNull().toString() ).getTime() );
    } catch ( ParseException e ) {
      e.printStackTrace();
    }

    typeTest( ImmutableList.of( stringNotNullable[ 0 ], dateNotNullable[ 0 ], intNotNullable[ 0 ] ),
      ImmutableList.of( stringNotNullable[ 1 ], dateNotNullable[ 1 ], intNotNullable[ 1 ] ),
      data( new Object[][] { { null, null, null } } ),  // NULL values passed in
      data( new Object[][] { { "DefaultValue", expectedTestDate, 1010l } } ) ); // should match ifNull
  }

  protected List<Field> pdiFields( TestField... fields ) {
    return Arrays.stream( fields )
      .map( field -> builder()
        .name( field.name )
        .path( field.path )
        .type( ValueMetaBase.getType( field.type ) )
        .dateFormat( new SimpleDateFormat( "M/d/yy hh:mm a" ) )
        .build() )
      .collect( Collectors.toList() );
  }

  protected abstract List<Field> fileFormatFields( TestField... fields );

  protected List<Row> data( Object[][] vals ) {
    return Arrays.stream( vals )
      .map( o -> new KettleRow( DataTypes.createStructType( Collections.emptyList() ), o ) )
      .collect( Collectors.toList() );
  }

  protected abstract TypeMapper<StructType> makeTypeMapper( List<Field> input, List<Field> output );

  protected RowMeta getRowMeta( List<Field> input ) {
    RowMeta rowmeta = new RowMeta();
    input.stream()
      .forEach( inputField -> {
        final ValueMetaBase meta = new ValueMetaBase( inputField.getName(), inputField.getType() );
        meta.setPrecision( inputField.getPrecision() );
        meta.setLength( inputField.getLength() );
        meta.setConversionMask( inputField.getDateFormat().toPattern() );
        rowmeta.addValueMeta( meta );
      } );
    return rowmeta;
  }

  protected abstract String writeOutput( List<Field> inputFields, List<Field> outputFields, List<Row> values )
    throws Exception;

  protected void typeTest( List<Field> inputToOutputStep, List<Field> outputStepFieldList, List<Row> values )
    throws Exception {
    typeTest( inputToOutputStep, outputStepFieldList, values, values );
  }

  protected void typeTest(
    List<Field> inputToOutputStep, List<Field> outputStepFieldList, List<Row> values, List<Row> expectedValues )
    throws Exception {
    typeTest( inputToOutputStep, outputStepFieldList, values, expectedValues, new String[] {} );
  }

  // ommittedFields is an array of field names that should not appear in the "getFields" list when reading back the
  // file.  This tests cases where new fields were added to the file, or fields were deleted from the input step list.
  protected void typeTest( List<Field> inputToOutputStep, List<Field> outputStepFieldList, List<Row> values,
                           List<Row> expectedValues,
                           String[] omittedFields ) throws Exception {
    typeTest( inputToOutputStep, outputStepFieldList, values, expectedValues, omittedFields, inputToOutputStep );
  }

  //This form is used for conversion tests where the ending vmi type will not match the source vmi type
  protected void typeTest( List<Field> inputToOutputStep, List<Field> outputStepFieldList, List<Row> values,
                           List<Row> expectedValues, List<Field> inputStepFieldList
  ) throws Exception {
    typeTest( inputToOutputStep, outputStepFieldList, values, expectedValues, new String[ 0 ], inputStepFieldList );
  }

  protected void typeTest( List<Field> inputToOutputStep, List<Field> outputStepFieldList, List<Row> values,
                           List<Row> expectedValues,
                           String[] omittedFields, List<Field> inputStepFieldList ) throws Exception {
    lenient().when( transMeta.getStepFields( any( String.class ) ) ).thenReturn( getRowMeta( outputStepFieldList ) );

    TypeMapper<StructType> typeMapper = makeTypeMapper( inputToOutputStep, outputStepFieldList );
    final String outputPath = writeOutput( inputToOutputStep, outputStepFieldList, values );
    StructType schema = typeMapper.schema();
    for ( int i = 0; i < schema.size(); i++ ) {
      assertEquals( "Written spark type does not match expected type", schema.fields()[ i ].dataType(),
        SparkDataType.getDataType(
          iFormatDataTypeProvider.getDataType( outputStepFieldList.get( i ).getType() ).getSparkSqlType() ) );
    }
    //Now read the file back in
    List<Row> rowsReadInUsingVanilla = readInUsingVanillaSpark( schema, outputPath );

    List<Row> rowsReadIn = readInUsingInputOp( outputPath, inputStepFieldList, outputStepFieldList, omittedFields );

    List<Integer> inputIndices = getInputIndices( inputStepFieldList, outputStepFieldList );

    assertEquals( outputStepFieldList.size(), rowsReadInUsingVanilla.get( 0 ).size() );
    List<String> omitFieldsList = Arrays.asList( omittedFields );
    for ( int i = 0; i < rowsReadIn.size(); i++ ) {
      Object[] valsLoadedFromSparkOp = RowUtil.getObjects( rowsReadIn.get( i ) );
      int omitFieldHitCount = 0;
      for ( int j = 0; j < outputStepFieldList.size(); j++ ) {
        if ( omitFieldsList.contains( inputStepFieldList.get( j ).getName() ) ) {
          ++omitFieldHitCount;
        } else {
          Object expectedVal =
            RowUtil.getObjects( expectedValues.get( i ) )[ inputIndices.get( j - omitFieldHitCount ) ];
          checkExpected( valsLoadedFromSparkOp[ j - omitFieldHitCount ], expectedVal );
        }
      }
    }
  }

  private List<Integer> getInputIndices( List<Field> in, List<Field> out ) {
    List<Integer> inputIndices = new ArrayList<>();
    for ( int i = 0; i < out.size(); i++ ) {
      for ( int j = 0; j < in.size(); j++ ) {
        if ( in.get( j ).getName().equals( out.get( i ).getName() ) ) {
          inputIndices.add( j );
          break;
        }
      }
    }
    return inputIndices;
  }

  protected abstract List<Row> readInUsingVanillaSpark(
    StructType schema, String outputPath ) throws IOException;

  /**
   * Setup field list for input step using the input/output fields of the file write
   *
   * @param outputPath
   * @param writeInputFields  the input fields to the write step ( with pdi types and names)
   * @param writeOutputfields the output fields to the format file (with format file types and names)
   * @param omittedFields     an array of fieldnames that should not be present in the getFields list of the input step
   * @return
   * @throws Exception
   */
  protected abstract List<Row> readInUsingInputOp( String outputPath, List<Field> writeInputFields,
                                                   List<Field> writeOutputfields, String[] omittedFields )
    throws Exception;

  private void checkExpected( Object fieldVal, Object expectedVal ) {
    if ( fieldVal instanceof BigDecimal ) {
      // probably a better way to check for numeric correctness.
      assertThat( (BigDecimal) fieldVal, closeTo( (BigDecimal) expectedVal, BigDecimal.valueOf( 0.000001d ) ) );
    } else if ( fieldVal instanceof Timestamp ) {
      // java.util.Date is treated as a timestamp, since java.sql.Date would truncate the time portion.
      expectedVal = ( (Timestamp) expectedVal ).getTime();
      assertEquals( expectedVal, ( (Timestamp) fieldVal ).getTime() );
    } else if ( fieldVal instanceof byte[] ) {
      assertArrayEquals( (byte[]) expectedVal, (byte[]) fieldVal );
    } else {
      assertEquals( expectedVal, fieldVal );
    }
  }

  static class TestField {
    String path;
    String name;
    String type;

    private TestField( String name, String path, String type ) {
      this.name = name;
      this.type = type;
      this.path = path;
    }

    static TestField of( String name, String type ) {
      return new TestField( name, name, type );
    }

    static TestField of( String name, String path, String type ) {
      return new TestField( name, path, type );
    }
  }
}
