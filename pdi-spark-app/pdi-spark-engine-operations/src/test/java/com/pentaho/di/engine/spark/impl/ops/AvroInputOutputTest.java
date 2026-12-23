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
import com.pentaho.di.engine.spark.impl.typehandling.AvroSpec;
import com.pentaho.di.engine.spark.impl.typehandling.AvroTypeMapper;
import com.pentaho.di.engine.spark.impl.typehandling.FormatDataTypeProvider;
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
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.avro.input.AvroInputField;
import org.pentaho.di.trans.steps.avro.input.AvroInputMetaBase;
import org.pentaho.di.trans.steps.avro.output.AvroOutputField;
import org.pentaho.di.trans.steps.avro.output.AvroOutputMetaBase;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Timestamp;
import java.text.DateFormat;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

import static com.pentaho.di.engine.spark.api.Field.FieldBuilder.builder;
import static com.pentaho.di.engine.spark.impl.ops.FormatInputOutputOperationTest.TestField.of;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Runs tests defined in {@link FormatInputOutputOperationTest}
 */
public class AvroInputOutputTest extends FormatInputOutputOperationTest {

  static final String DATE_STRING = "2001/11/01 00:00:00.000";
  @Spy
  AvroInputMetaBase avroInput;
  @Spy AvroOutputMetaBase avroOutput;
  @Mock Transformation transformation;
  @Captor ArgumentCaptor<CompletableFuture<Dataset<Row>>> output;
  @Captor ArgumentCaptor<Runnable> runnable;
  Timestamp testDate;
  @Mock private Subscriber subscriber;
  private DateFormat dateFormat = new SimpleDateFormat( "yyyy/MM/dd HH:mm:ss.SSS" );

  {
    outputStepName = "AvroOutput";
    inputStepName = "AvroInput";
    outputFactory = AvroOutputSparkOperation.factory();
    inputFactory = AvroInputSparkOperation.factory();
    iFormatDataTypeProvider = new FormatDataTypeProvider( AvroSpec.DataType.class );

    stringNotNullable = notNullable( "name", ValueMetaInterface.TYPE_STRING,
      AvroSpec.DataType.STRING.getId(), "DefaultValue", null );

    dateNotNullable = notNullable( "dateNotNullable", ValueMetaInterface.TYPE_DATE,
      AvroSpec.DataType.TIMESTAMP_MILLIS.getId(), "1969-12-31",
      new SimpleDateFormat( "yyyy-MM-dd" ) );

    intNotNullable = notNullable( "intNotNullable", ValueMetaInterface.TYPE_INTEGER,
      AvroSpec.DataType.LONG.getId(), "1010", null );

    try {
      testDate = new Timestamp( dateFormat.parse( DATE_STRING ).getTime() );
    } catch ( ParseException e ) {
      e.printStackTrace();
    }
  }


  protected String writeOutput( List<Field> inputFields, List<Field> outputFields, List<Row> values )
    throws Exception {
    final String outputPath = temporaryFolder.getRoot().getAbsolutePath() + "/foo.avro";
    avroOutput.setOutputFields( getOutputFields( outputFields ) );
    avroOutput.setFilename( outputPath );

    StructTypeMapper structTypeMapper = new StructTypeMapper( inputFields, inputFields );
    StructType schema = structTypeMapper.schema();
    Dataset<Row> rowDataset = sparkSession.createDataset( values, Encoders.row( schema ) );

    StepMeta meta = new StepMeta( "AvroOutput", "name", avroOutput );
    meta.setStepMetaInterface( avroOutput );
    when( transMeta.getStepFields( meta ) ).thenReturn( getRowMeta( inputFields ) );

    meta.setParentTransMeta( transMeta );
    avroOutput.setParentStepMeta( meta );

    new AvroOutputSparkOperation( operation, transformation, meta, javaSparkContext, executionContext )
      .saveDefaultAction( rowDataset );
    return outputPath;
  }

  protected TypeMapper<StructType> makeTypeMapper( List<Field> input, List<Field> output ) {

    List<AvroOutputField> avroOutputFields = getAvroOutputFields( output );

    RowMeta rowmeta = getRowMeta( input );
    return new AvroTypeMapper( rowmeta, avroOutputFields, false, AvroSpec.DataType.class );
  }

  protected List<AvroOutputField> getAvroOutputFields( List<Field> output ) {
    return output.stream()
      .map( outputField -> {
        AvroOutputField field = new AvroOutputField();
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

    avroInput.setDataLocation( outputPath, AvroInputMetaBase.LocationDescriptor.FILE_NAME );
    avroInput.setInputFields( getInputFields( writeInputFields, writeOutputFields, omittedFields ) );


    when( operation.getId() ).thenReturn( "name" );

    StepMeta meta = new StepMeta( "AvroInput", "name", avroInput );
    meta.setStepMetaInterface( avroInput );
    TransMeta transM = new TransMeta();

    transM.addStep( meta );

    meta.setParentTransMeta( transM );
    AvroInputSparkOperation inputSparkOperation =
      new AvroInputSparkOperation( operation, transformation, meta, javaSparkContext, executionContext );

    when( subscriber.getMetricsAccumulator() ).thenReturn( metricsAccum );
    inputSparkOperation.apply( subscriber );
    verify( subscriber ).registerDriverAction( runnable.capture() );
    verify( subscriber ).setDatasetOutput( output.capture() );
    runnable.getValue().run();
    return output.getValue().get().collectAsList();
  }

  private List<AvroOutputField> getOutputFields( List<Field> output ) {
    return output.stream()
      .map( outputField -> {
        AvroOutputField field = new AvroOutputField();
        field.setFormatType( outputField.getType() );
        field.setPentahoFieldName( outputField.getName() );
        field.setFormatFieldName( outputField.getName() );
        field.setDefaultValue( outputField.getIfNull().toString() );
        field.setAllowNull( outputField.isNullable() );
        return field;
      } )
      .collect( Collectors.toList() );
  }

  private List<AvroInputField> getInputFields( List<Field> writeInputFields, List<Field> writeOutputFields,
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
        AvroInputField field = new AvroInputField();
        int avroType = outputField.getType();
        if ( avroType == AvroSpec.DataType.DATE.getId() ) {
          avroType =
            AvroSpec.DataType.INTEGER.getId(); //Dates look like integers when read back from Avro file in AEL
        } else if ( avroType == AvroSpec.DataType.TIMESTAMP_MILLIS.getId() ) {
          avroType = AvroSpec.DataType.LONG.getId();
        }
        field.setFormatType( avroType );
        field.setPentahoType( inputField.getType() );
        field.setPentahoFieldName( inputField.getName() );
        field.setAvroFieldName( outputField.getName() );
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
      .format( "com.databricks.spark.avro" )
      .load( files )
      .collectAsList();
  }

  @Test
  @Override
  public void testDateAndTimestamp() throws Exception {
    typeTest(
      pdiFields( of( "dtField", "Date" ), of( "tsField", "Timestamp" ) ),
      fileFormatFields( of( "dtField", "Timestamp" ), of( "tsField", "TIMESTAMP_MILLIS" ) ),
      data( new Object[][] { { testDate, new Timestamp( 10101010L ) } } )
    );
  }

  @Override
  public void testBignumberMappedToDecimal() throws Exception {
    //Cannot test Big Decimal with Avro, it is unsupported
  }

  @Override
  protected List<Field> fileFormatFields( TestField... fields ) {
    return Arrays.stream( fields )
      .map( field -> builder()
        .name( field.name )
        .path( field.path )
        .type( testTypeToAvroType( field.type ) )
        .build() )
      .collect( Collectors.toList() );
  }

  private int testTypeToAvroType( String testType ) {
    if ( testType.equals( "Timestamp" ) ) {
      return AvroSpec.DataType.TIMESTAMP_MILLIS.getId();
    }
    return AvroSpec.DataType.valueOf( testType.toUpperCase() ).getId();
  }

}
