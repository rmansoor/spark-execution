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
import com.pentaho.di.engine.spark.impl.typehandling.OrcSpec;
import com.pentaho.di.engine.spark.impl.typehandling.OrcTypeMapper;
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
import org.pentaho.big.data.kettle.plugins.formats.orc.OrcInputField;
import org.pentaho.big.data.kettle.plugins.formats.orc.input.OrcInputMetaBase;
import org.pentaho.big.data.kettle.plugins.formats.orc.output.OrcOutputField;
import org.pentaho.big.data.kettle.plugins.formats.orc.output.OrcOutputMetaBase;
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
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

import static com.pentaho.di.engine.spark.api.Field.FieldBuilder.builder;
import static com.pentaho.di.engine.spark.impl.ops.FormatInputOutputOperationTest.TestField.of;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Runs tests defined in {@link FormatInputOutputOperationTest}
 */
public class OrcInputOutputTest extends FormatInputOutputOperationTest {

  static final String DATE_STRING = "2001/11/01 00:00:00.000";
  static final int DATE_INT = 11627;
  private final DateFormat dateFormat = new SimpleDateFormat( "yyyy/MM/dd HH:mm:ss.SSS" );
  @Spy OrcInputMetaBase orcInput;
  @Spy OrcOutputMetaBase orcOutput;
  @Mock Transformation transformation;
  @Captor ArgumentCaptor<CompletableFuture<Dataset<Row>>> output;
  @Captor ArgumentCaptor<Runnable> runnable;
  Timestamp testDate;
  @Mock private Subscriber subscriber;

  {
    outputStepName = "OrcOutput";
    inputStepName = "OrcInput";
    outputFactory = OrcOutputSparkOperation.factory();
    inputFactory = OrcInputSparkOperation.factory();
    iFormatDataTypeProvider = new FormatDataTypeProvider( OrcSpec.DataType.class );

    stringNotNullable = notNullable( "name", ValueMetaInterface.TYPE_STRING,
      OrcSpec.DataType.STRING.getId(), "DefaultValue", null );

    dateNotNullable = notNullable( "dateNotNullable", ValueMetaInterface.TYPE_DATE,
      OrcSpec.DataType.TIMESTAMP.getId(), "1969-12-31",
      new SimpleDateFormat( "yyyy-MM-dd" ) );

    intNotNullable = notNullable( "intNotNullable", ValueMetaInterface.TYPE_INTEGER,
      OrcSpec.DataType.BIGINT.getId(), "1010", null );

    try {
      testDate = new Timestamp( dateFormat.parse( DATE_STRING ).getTime() );
    } catch ( ParseException e ) {
      e.printStackTrace();
    }
  }

  protected String writeOutput( List<Field> inputFields, List<Field> outputFields, List<Row> values )
    throws Exception {
    final String outputPath = temporaryFolder.getRoot().getAbsolutePath() + "/foo.orc";
    orcOutput.setOutputFields( getOutputFields( outputFields ) );
    orcOutput.setFilename( outputPath );

    StructTypeMapper structTypeMapper = new StructTypeMapper( inputFields, inputFields );
    StructType schema = structTypeMapper.schema();
    Dataset<Row> dataset = sparkSession.createDataset( values, Encoders.row( schema ) );

    StepMeta meta = new StepMeta( "OrcOutput", "name", orcOutput );
    meta.setStepMetaInterface( orcOutput );
    when( transMeta.getStepFields( meta ) ).thenReturn( getRowMeta( inputFields ) );

    meta.setParentTransMeta( transMeta );
    orcOutput.setParentStepMeta( meta );

    new OrcOutputSparkOperation( operation, transformation, meta, javaSparkContext, executionContext )
      .saveDefaultAction( dataset );
    return outputPath;
  }

  protected TypeMapper<StructType> makeTypeMapper( List<Field> input, List<Field> output ) {

    List<OrcOutputField> orcOutputFields = getOrcOutputFields( output );

    RowMeta rowmeta = getRowMeta( input );
    return new OrcTypeMapper( rowmeta, orcOutputFields, false, OrcSpec.DataType.class );
  }

  protected List<OrcOutputField> getOrcOutputFields( List<Field> output ) {
    return output.stream()
      .map( outputField -> {
        OrcOutputField field = new OrcOutputField();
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

    orcInput.inputFiles = new FormatInputFile();
    orcInput.inputFiles.fileName = new String[] { outputPath };
    orcInput.inputFiles.fileMask = new String[ 1 ];
    orcInput.inputFiles.excludeFileMask = new String[ 1 ];
    orcInput.inputFiles.fileRequired = new String[ 1 ];
    orcInput.inputFiles.includeSubFolders = new String[ 1 ];
    orcInput.inputFiles.environment = new String[ 1 ];
    orcInput.setInputFields( getInputFields( writeInputFields, writeOutputFields, omittedFields ) );

    when( operation.getId() ).thenReturn( "name" );

    StepMeta meta = new StepMeta( "OrcInput", "name", orcInput );
    meta.setStepMetaInterface( orcInput );
    TransMeta transM = new TransMeta();

    transM.addStep( meta );

    meta.setParentTransMeta( transM );
    OrcInputSparkOperation inputSparkOperation =
      new OrcInputSparkOperation( operation, transformation, meta, javaSparkContext, executionContext );
    lenient().when( transMeta.findStep( null ) ).thenReturn( meta );

    when( subscriber.getMetricsAccumulator() ).thenReturn( metricsAccum );
    inputSparkOperation.apply( subscriber );
    verify( subscriber ).registerDriverAction( runnable.capture() );
    verify( subscriber ).setDatasetOutput( output.capture() );
    runnable.getValue().run();
    return output.getValue().get().collectAsList();
  }

  private List<OrcOutputField> getOutputFields( List<Field> output ) {
    return output.stream()
      .map( outputField -> {
        OrcOutputField field = new OrcOutputField();
        field.setFormatType( outputField.getType() );
        field.setPentahoFieldName( outputField.getName() );
        field.setFormatFieldName( outputField.getName() );
        field.setDefaultValue( outputField.getIfNull().toString() );
        field.setAllowNull( outputField.isNullable() );
        return field;
      } )
      .collect( Collectors.toList() );
  }

  private List<OrcInputField> getInputFields( List<Field> writeInputFields, List<Field> writeOutputFields,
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
        OrcInputField field = new OrcInputField();
        int orcType = outputField.getType();
        if ( orcType == OrcSpec.DataType.DATE.getId() ) {
          orcType =
            OrcSpec.DataType.INTEGER.getId(); //Dates look like integers when read back from Orc file in AEL
        } else if ( orcType == OrcSpec.DataType.TIMESTAMP.getId() ) {
          orcType = OrcSpec.DataType.BIGINT.getId();
        }
        field.setFormatType( orcType );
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
      .format( "orc" )
      .load( files )
      .collectAsList();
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
  public void testIntegerConversionToSmallInt() throws Exception {
    typeTest(
      pdiFields( of( "integerToSmallInt", "integer" ) ),
      fileFormatFields( of( "integerToSmallInt", "Smallint" ) ),
      data( new Object[][] { { 123L } } ),
      data( new Object[][] { { 123L } } ),
      pdiFields( of( "integerToSmallInt", "integer" ) )
    );
  }

  @Override
  protected List<Field> fileFormatFields( TestField... fields ) {
    return Arrays.stream( fields )
      .map( field -> builder()
        .name( field.name )
        .path( field.path )
        .type( testTypeToOrcType( field.type ) )
        .build() )
      .collect( Collectors.toList() );
  }

  private int testTypeToOrcType( String testType ) {
    if ( testType.equals( "Timestamp" ) ) {
      return OrcSpec.DataType.TIMESTAMP.getId();
    }
    if ( testType.equals( "DATE" ) ) {
      return OrcSpec.DataType.TIMESTAMP.getId();
    }
    return OrcSpec.DataType.valueOf( testType.toUpperCase() ).getId();
  }
}
