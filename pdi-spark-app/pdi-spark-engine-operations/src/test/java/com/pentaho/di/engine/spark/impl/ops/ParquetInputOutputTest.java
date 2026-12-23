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

import com.pentaho.di.engine.spark.api.Field;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.api.TypeMapper;
import com.pentaho.di.engine.spark.impl.typehandling.FormatDataTypeProvider;
import com.pentaho.di.engine.spark.impl.typehandling.ParquetSpec;
import com.pentaho.di.engine.spark.impl.typehandling.ParquetTypeMapper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructType;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.Spy;
import org.pentaho.big.data.kettle.plugins.formats.FormatInputFile;
import org.pentaho.big.data.kettle.plugins.formats.parquet.input.ParquetInputField;
import org.pentaho.big.data.kettle.plugins.formats.parquet.input.ParquetInputMetaBase;
import org.pentaho.big.data.kettle.plugins.formats.parquet.output.ParquetOutputField;
import org.pentaho.big.data.kettle.plugins.formats.parquet.output.ParquetOutputMetaBase;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Timestamp;
import java.text.DateFormat;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

import static com.pentaho.di.engine.spark.api.Field.FieldBuilder.builder;
import static com.pentaho.di.engine.spark.impl.ops.FormatInputOutputOperationTest.TestField.of;
import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Runs tests defined in {@link FormatInputOutputOperationTest}
 */
public class ParquetInputOutputTest extends FormatInputOutputOperationTest {

  static final String DATE_STRING = "2001/11/01 00:00:00.000";
  static final int DATE_INT = 11627;
  private final DateFormat dateFormat = new SimpleDateFormat( "yyyy/MM/dd HH:mm:ss.SSS" );
  @Spy ParquetInputMetaBase parquetInput;
  @Spy ParquetOutputMetaBase parquetOutput;
  @Mock Transformation transformation;
  @Captor ArgumentCaptor<CompletableFuture<Dataset<Row>>> output;
  @Captor ArgumentCaptor<Runnable> runnable;
  Timestamp testDate;
  @Mock private Subscriber subscriber;

  {
    outputStepName = "ParquetOutput";
    inputStepName = "ParquetInput";
    outputFactory = ParquetOutputSparkOperation.factory();
    inputFactory = ParquetInputSparkOperation.factory();
    iFormatDataTypeProvider = new FormatDataTypeProvider( ParquetSpec.DataType.class );

    stringNotNullable = notNullable( "name", ValueMetaInterface.TYPE_STRING,
      ParquetSpec.DataType.UTF8.getId(), "DefaultValue", null );

    dateNotNullable = notNullable( "dateNotNullable", ValueMetaInterface.TYPE_DATE,
      ParquetSpec.DataType.TIMESTAMP_MILLIS.getId(), "1969-12-31",
      new SimpleDateFormat( "yyyy-MM-dd" ) );

    intNotNullable = notNullable( "intNotNullable", ValueMetaInterface.TYPE_INTEGER,
      ParquetSpec.DataType.INT_64.getId(), "1010", null );

    try {
      testDate = new Timestamp( dateFormat.parse( DATE_STRING ).getTime() );
    } catch ( ParseException e ) {
      e.printStackTrace();
    }
  }

  protected String writeOutput( List<Field> inputFields, List<Field> outputFields, List<Row> values )
    throws Exception {
    final String outputPath = temporaryFolder.getRoot().getAbsolutePath() + "/foo.parquet";
    parquetOutput.setOutputFields( getOutputFields( outputFields ) );
    parquetOutput.setFilename( outputPath );


    StructTypeMapper structTypeMapper = new StructTypeMapper( inputFields, inputFields );
    StructType schema = structTypeMapper.schema();
    Dataset<Row> dataset = sparkSession.createDataset( values, Encoders.row( schema ) );

    StepMeta meta = new StepMeta( "ParquetOutput", "name", parquetOutput );
    meta.setStepMetaInterface( parquetOutput );
    when( transMeta.getStepFields( meta ) ).thenReturn( getRowMeta( inputFields ) );

    meta.setParentTransMeta( transMeta );
    parquetOutput.setParentStepMeta( meta );

    new ParquetOutputSparkOperation( operation, transformation, meta, javaSparkContext, executionContext )
      .saveDefaultAction( subscriber, dataset, metricsAccum );
    return outputPath;
  }

  protected TypeMapper<StructType> makeTypeMapper( List<Field> input, List<Field> output ) {

    List<ParquetOutputField> parquetOutputFields = getParquetOutputFields( output );

    RowMeta rowmeta = getRowMeta( input );
    return new ParquetTypeMapper( rowmeta, parquetOutputFields, false );
  }

  protected List<ParquetOutputField> getParquetOutputFields( List<Field> output ) {
    return output.stream()
      .map( outputField -> {
        ParquetOutputField field = new ParquetOutputField();
        field.setFormatType( outputField.getType() );
        field.setPentahoFieldName( outputField.getName() );
        field.setFormatFieldName( outputField.getPath() );
        field.setAllowNull( outputField.isNullable() );
        field.setDefaultValue( outputField.getIfNull().toString() );
        return field;
      } )
      .collect( Collectors.toList() );
  }

  protected List<Row> readInUsingInputOp( String outputPath,
                                          List<Field> writeInputFields, List<Field> writeOutputFields,
                                          String[] omittedFields )
    throws Exception {

    parquetInput.inputFiles = new FormatInputFile();
    parquetInput.inputFiles.fileName = new String[] { outputPath };
    parquetInput.inputFiles.fileMask = new String[ 1 ];
    parquetInput.inputFiles.excludeFileMask = new String[ 1 ];
    parquetInput.inputFiles.fileRequired = new String[ 1 ];
    parquetInput.inputFiles.includeSubFolders = new String[ 1 ];
    parquetInput.inputFiles.environment = new String[ 1 ];
    parquetInput.setInputFields( getInputFields( writeInputFields, writeOutputFields, omittedFields ) );

    when( operation.getId() ).thenReturn( "name" );

    StepMeta meta = new StepMeta( "ParquetInput", "name", parquetInput );
    meta.setStepMetaInterface( parquetInput );
    TransMeta transM = new TransMeta();

    transM.addStep( meta );

    meta.setParentTransMeta( transM );
    ParquetInputSparkOperation inputSparkOperation =
      new ParquetInputSparkOperation( operation, transformation, meta, javaSparkContext, executionContext );
    lenient().when( transMeta.findStep( null ) ).thenReturn( meta );

    when( subscriber.getMetricsAccumulator() ).thenReturn( metricsAccum );
    inputSparkOperation.apply( subscriber );
    verify( subscriber ).registerDriverAction( runnable.capture() );
    verify( subscriber ).setDatasetOutput( output.capture() );
    runnable.getValue().run();
    return output.getValue().get().collectAsList();
  }

  private List<ParquetOutputField> getOutputFields( List<Field> output ) {
    return output.stream()
      .map( outputField -> {
        ParquetOutputField field = new ParquetOutputField();
        field.setFormatType( outputField.getType() );
        field.setPentahoFieldName( outputField.getName() );
        field.setFormatFieldName( outputField.getName() );
        field.setDefaultValue( outputField.getIfNull().toString() );
        field.setAllowNull( outputField.isNullable() );
        return field;
      } )
      .collect( Collectors.toList() );
  }

  private List<ParquetInputField> getInputFields( List<Field> writeInputFields, List<Field> writeOutputFields,
                                                  String[] omitFields ) {
    List<String> omitFieldsList = Arrays.asList( omitFields );
    return writeOutputFields.stream()
      .filter( outputField -> !omitFieldsList.contains( outputField.getName() ) )
      .map( outputField -> {
        Field inputField = writeInputFields.stream()
          .filter( f -> f.getName().equals( outputField.getName() ) )
          .findFirst()
          .orElseThrow( () -> new RuntimeException(
            "Could not find corresponding fields for " + outputField.getName() + " in input field list." ) );
        ParquetInputField field = new ParquetInputField();
        int parquetType = outputField.getType();
        if ( parquetType == ParquetSpec.DataType.TIMESTAMP_MILLIS.getId() ) {
          parquetType =
            ParquetSpec.DataType.INT_64.getId(); //Dates look like integers when read back from Parquet file in AEL
        } else if ( parquetType == ParquetSpec.DataType.TIME_MILLIS.getId() ) {
          parquetType = ParquetSpec.DataType.INT_32.getId();
        }
        field.setFormatType( parquetType );
        field.setPentahoType( inputField.getType() );
        field.setPentahoFieldName( inputField.getName() );
        field.setFormatFieldName( outputField.getName() );
        return field;
      } )
      .collect( Collectors.toList() );
  }

  protected List<org.apache.spark.sql.Row> readInUsingVanillaSpark(
    StructType schema, String outputPath ) throws IOException {
    String[] files = Files.list( Paths.get( outputPath ) )
      .map( Path::toString )
      .toArray( String[]::new );
    return Util.getSparkSession()
      .read()
      .format( "parquet" )
      .load( files )
      .toJavaRDD()
      .collect();
  }

  @Test
  public void testIgnoreEmptyFolder() throws Exception {
    boolean originalValue = parquetInput.isIgnoreEmptyFolder();
    parquetInput.setIgnoreEmptyFolder( true );
    List<Row> rowsReadIn =
      readInUsingInputOp( temporaryFolder.getRoot().getAbsolutePath(), new ArrayList<>(), new ArrayList<>(),
        new String[] {} );
    assertEquals( 0, rowsReadIn.size() );
    parquetInput.setIgnoreEmptyFolder( originalValue );
  }

  @Test
  public void testError() throws Exception {
    try {
      List<Row> rowsReadIn =
        readInUsingInputOp( temporaryFolder.getRoot().getAbsolutePath(), new ArrayList<>(), new ArrayList<>(),
          new String[] {} );
    } catch ( Exception e ) {
      assertEquals( null, e.getCause() );
    }
  }

  @Test
  @Override
  public void testDateAndTimestamp() throws Exception {
    typeTest(
      pdiFields( of( "dtField", "Date" ), of( "tsField", "Timestamp" ) ),
      fileFormatFields( of( "dtField", "DATE" ), of( "tsField", "TIMESTAMP" ) ),
      data( new Object[][] { { testDate, new Timestamp( 10101010L ) } } )
    );
  }

  @Override
  public void testBignumberMappedToDecimal() throws Exception {
    typeTest(
      pdiFields( of( "bigNum", "BigNumber" ) ),
      fileFormatFields( of( "bigNum", "DECIMAL" ) ),
      data( new Object[][] { { new BigDecimal( "101.101" ) } } )
    );
  }

  @Test
  public void testIntegerConversionToInt8() throws Exception {
    typeTest(
      pdiFields( of( "integerToInt8", "integer" ) ),
      fileFormatFields( of( "integerToInt8", "INT_8" ) ),
      data( new Object[][] { { 123L } } ),
      data( new Object[][] { { 123L } } ),
      pdiFields( of( "integerToInt8", "integer" ) )
    );
  }

  @Test
  public void testIntegerConversionToInt16() throws Exception {
    typeTest(
      pdiFields( of( "integerToInt16", "integer" ) ),
      fileFormatFields( of( "integerToInt16", "INT_16" ) ),
      data( new Object[][] { { 123L } } ),
      data( new Object[][] { { 123L } } ),
      pdiFields( of( "integerToInt16", "integer" ) )
    );
  }

  @Test
  public void testIntegerConversionToInt32() throws Exception {
    typeTest(
      pdiFields( of( "integerToInt32", "integer" ) ),
      fileFormatFields( of( "integerToInt32", "INT_32" ) ),
      data( new Object[][] { { 123L } } ),
      data( new Object[][] { { 123L } } ),
      pdiFields( of( "integerToInt32", "integer" ) )
    );
  }

  @Test
  public void testIntegerConversionToInt64() throws Exception {
    typeTest(
      pdiFields( of( "integerToInt64", "integer" ) ),
      fileFormatFields( of( "integerToInt64", "INT_64" ) ),
      data( new Object[][] { { 123L } } ),
      data( new Object[][] { { 123L } } ),
      pdiFields( of( "integerToInt64", "integer" ) )
    );
  }

  @Override
  protected List<Field> fileFormatFields( TestField... fields ) {
    return Arrays.stream( fields )
      .map( field -> builder()
        .name( field.name )
        .path( field.path )
        .type( testTypeToParquetType( field.type ) )
        .build() )
      .collect( Collectors.toList() );
  }

  private int testTypeToParquetType( String testType ) {
    if ( testType.equalsIgnoreCase( "Integer" ) ) {
      return ParquetSpec.DataType.INT_64.getId();
    }

    if ( testType.equalsIgnoreCase( "Timestamp" ) ) {
      return ParquetSpec.DataType.TIMESTAMP_MILLIS.getId();
    }

    if ( testType.equalsIgnoreCase( "String" ) ) {
      return ParquetSpec.DataType.UTF8.getId();
    }

    if ( testType.equalsIgnoreCase( "DATE" ) ) {
      return ParquetSpec.DataType.TIMESTAMP_MILLIS.getId();
    }

    return ParquetSpec.DataType.valueOf( testType.toUpperCase() ).getId();
  }

}
