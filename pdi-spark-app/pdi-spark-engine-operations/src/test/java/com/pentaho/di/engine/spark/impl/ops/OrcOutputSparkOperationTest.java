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

import com.google.common.collect.ImmutableSet;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.logger.OperationLogger;
import com.pentaho.di.engine.spark.impl.typehandling.OrcSpec;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.StructType;
import org.junit.Test;
import org.mockito.Mock;
import org.pentaho.big.data.kettle.plugins.formats.orc.output.OrcOutputField;
import org.pentaho.big.data.kettle.plugins.formats.orc.output.OrcOutputMetaBase;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.bowl.Bowl;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaBigNumber;
import org.pentaho.di.core.row.value.ValueMetaBinary;
import org.pentaho.di.core.row.value.ValueMetaBoolean;
import org.pentaho.di.core.row.value.ValueMetaDate;
import org.pentaho.di.core.row.value.ValueMetaInteger;
import org.pentaho.di.core.row.value.ValueMetaInternetAddress;
import org.pentaho.di.core.row.value.ValueMetaNumber;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.di.core.row.value.ValueMetaTimestamp;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.Trans;
import org.pentaho.di.trans.TransHopMeta;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepDataInterface;
import org.pentaho.di.trans.step.StepInterface;
import org.pentaho.di.trans.step.StepMeta;

import java.math.BigDecimal;
import java.net.Inet4Address;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.GregorianCalendar;
import java.util.List;
import java.util.Optional;

import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;


/**
 * Created by rmansoor on 9/28/2017.
 */
public class OrcOutputSparkOperationTest extends BaseSparkTest {

  private Subscriber subscriber;
  @Mock private MetricsAccumulator metricsAccumulator;

  @Test
  public void testApply() throws Exception {

    RowMetaInterface testRowMeta = new RowMeta();
    testRowMeta.addValueMeta( new ValueMetaString( "StringField" ) );
    testRowMeta.addValueMeta( new ValueMetaBigNumber( "BigNumberField" ) );
    testRowMeta.addValueMeta( new ValueMetaBinary( "BinaryField" ) );
    testRowMeta.addValueMeta( new ValueMetaInternetAddress( "InetAddressField" ) );
    testRowMeta.addValueMeta( new ValueMetaBoolean( "BooleanField" ) );
    testRowMeta.addValueMeta( new ValueMetaInteger( "IntegerField" ) );
    testRowMeta.addValueMeta( new ValueMetaNumber( "NumberField" ) );
    ValueMetaTimestamp vmt = new ValueMetaTimestamp( "TimestampField" );
    vmt.setConversionMask( "MM/dd/yyyy HH:mm:ss" );
    testRowMeta.addValueMeta( vmt );
    ValueMetaDate vmd = new ValueMetaDate( "DateField" );
    vmd.setConversionMask( "MM/dd/yyyy" );
    testRowMeta.addValueMeta( vmd );

    OrcOutputMetaBase orcOutputMetaBase = new OrcOutputMetaBase() {
      @Override
      public StepInterface getStep( StepMeta stepMeta, StepDataInterface stepDataInterface, int i, TransMeta transMeta,
                                    Trans trans ) {
        return null;
      }

      @Override public StepDataInterface getStepData() {
        return null;
      }
    };

    List<OrcOutputField> outputFields = new ArrayList<>();

    OrcOutputField stringField = new OrcOutputField();
    stringField.setPentahoFieldName( "StringField" );
    stringField.setFormatFieldName( "StringField" );
    stringField.setDefaultValue( "MyDefault" );
    stringField.setAllowNull( true );
    stringField.setPentahoType( 2 );
    stringField.setFormatType( OrcSpec.DataType.STRING.getId() );

    OrcOutputField bignumberField = new OrcOutputField();
    bignumberField.setPentahoFieldName( "BigNumberField" );
    bignumberField.setFormatFieldName( "BigNumberField" );
    bignumberField.setDefaultValue( "020000: 7f45 4c46 0101 0100 0000 0000 0000 0000  .ELF............" );
    bignumberField.setAllowNull( true );
    bignumberField.setPentahoType( 6 );
    bignumberField.setFormatType( OrcSpec.DataType.DECIMAL.getId() );

    OrcOutputField binaryField = new OrcOutputField();
    binaryField.setPentahoFieldName( "BinaryField" );
    binaryField.setFormatFieldName( "BinaryField" );
    binaryField.setDefaultValue( "5455.77" );
    binaryField.setAllowNull( true );
    binaryField.setPentahoType( 8 );
    binaryField.setFormatType( OrcSpec.DataType.BINARY.getId() );

    OrcOutputField inetAddressField = new OrcOutputField();
    inetAddressField.setPentahoFieldName( "InetAddressField" );
    inetAddressField.setFormatFieldName( "InetAddressField" );
    inetAddressField.setDefaultValue( "www.yahoo.com" );
    inetAddressField.setAllowNull( true );
    inetAddressField.setPentahoType( 10 );
    inetAddressField.setFormatType( OrcSpec.DataType.STRING.getId() );

    OrcOutputField booleanField = new OrcOutputField();
    booleanField.setPentahoFieldName( "BooleanField" );
    booleanField.setFormatFieldName( "BooleanField" );
    booleanField.setDefaultValue( "false" );
    booleanField.setAllowNull( true );
    booleanField.setPentahoType( 4 );
    booleanField.setFormatType( OrcSpec.DataType.BOOLEAN.getId() );

    OrcOutputField integerField = new OrcOutputField();
    integerField.setPentahoFieldName( "IntegerField" );
    integerField.setFormatFieldName( "IntegerField" );
    integerField.setDefaultValue( "78" );
    integerField.setAllowNull( true );
    integerField.setPentahoType( 5 );
    integerField.setFormatType( OrcSpec.DataType.INTEGER.getId() );

    OrcOutputField numberField = new OrcOutputField();
    numberField.setPentahoFieldName( "NumberField" );
    numberField.setFormatFieldName( "NumberField" );
    numberField.setDefaultValue( "567567" );
    numberField.setAllowNull( true );
    numberField.setPentahoType( 1 );
    numberField.setFormatType( OrcSpec.DataType.DOUBLE.getId() );

    OrcOutputField timestampField = new OrcOutputField();
    timestampField.setPentahoFieldName( "TimestampField" );
    timestampField.setFormatFieldName( "TimestampField" );
    timestampField.setDefaultValue( "11/26/2017 11:11:11" );
    timestampField.setAllowNull( true );
    timestampField.setPentahoType( 9 );
    timestampField.setFormatType( OrcSpec.DataType.TIMESTAMP.getId() );

    OrcOutputField dateField = new OrcOutputField();
    dateField.setPentahoFieldName( "DateField" );
    dateField.setFormatFieldName( "DateField" );
    dateField.setDefaultValue( "01/26/2017" );
    dateField.setAllowNull( true );
    dateField.setPentahoType( 3 );
    dateField.setFormatType( OrcSpec.DataType.TIMESTAMP.getId() );

    outputFields.add( stringField );
    outputFields.add( bignumberField );
    outputFields.add( binaryField );
    outputFields.add( inetAddressField );
    outputFields.add( booleanField );
    outputFields.add( integerField );
    outputFields.add( numberField );
    outputFields.add( timestampField );
    outputFields.add( dateField );

    KettleEnvironment.init();

    orcOutputMetaBase.setOutputFields( outputFields );
    orcOutputMetaBase.setOverrideOutput( true );

    orcOutputMetaBase = spy( orcOutputMetaBase );

    TransMeta transMeta = spy( new TransMeta() );
    when( transMeta.getStepFields( "OrcOuputStepMeta" ) ).thenReturn( testRowMeta );

    StepMeta dataGridStepMeta = new StepMeta();
    dataGridStepMeta.setName( "DataGridStepMeta" );
    dataGridStepMeta.setParentTransMeta( transMeta );
    dataGridStepMeta.setStepMetaInterface( orcOutputMetaBase );

    StepMeta orcOutputStepMeta = new StepMeta();
    orcOutputStepMeta.setName( "OrcOuputStepMeta" );
    orcOutputStepMeta.setParentTransMeta( transMeta );

    orcOutputMetaBase.setParentStepMeta( orcOutputStepMeta );
    orcOutputStepMeta.setStepMetaInterface( orcOutputMetaBase );

    transMeta.addStep( dataGridStepMeta );
    transMeta.addStep( orcOutputStepMeta );
    TransHopMeta transHopMeta = new TransHopMeta();
    transHopMeta.setFromStep( dataGridStepMeta );
    transHopMeta.setToStep( orcOutputStepMeta );
    transHopMeta.setEnabled( true );
    transMeta.addTransHop( transHopMeta );

    Transformation transformation = TransMetaConverter.convert( transMeta );
    SparkEngineContext executionContext = mock( SparkEngineContext.class );
    OrcOutputSparkOperation orcOutputSparkOperation = new OrcOutputSparkOperation( getOperation( transformation,
      "OrcOuputStepMeta" ), transformation, orcOutputStepMeta, javaSparkContext, executionContext );

    OrcOutputSparkOperation orcOutputSparkOperationSpy = spy( orcOutputSparkOperation );

    subscriber = mock( Subscriber.class );
    doAnswer( runRunnable() ).when( subscriber ).registerDriverAction( any( Runnable.class ) );
    when( subscriber.getExpectedOutputs() ).thenReturn( ImmutableSet.of( orcOutputSparkOperationSpy ) );
    when( subscriber.getLogger() ).thenReturn( mock( OperationLogger.class ) );
    when( subscriber.getMetricsAccumulator() ).thenReturn( metricsAccumulator );

    RowMetaInterface rowMeta = MetaHelper.getRowMeta( transMeta, "OrcOuputStepMeta" );

    Calendar calendar = new GregorianCalendar( 1970, Calendar.JANUARY, 1 );
    Timestamp date = new Timestamp( calendar.getTime().getTime() );
    calendar = new GregorianCalendar( 1971, Calendar.JANUARY, 1 );
    Timestamp timestamp = new Timestamp( calendar.getTime().getTime() );
    String binaryData = "000000: 7f45 4c46 0101 0100 0000 0000 0000 0000  .ELF............";
    BigDecimal defaultBigDecimal = new BigDecimal( "345345" );
    byte[] address = Inet4Address.getByName( "127.0.0.1" ).getAddress();

    Row dataRow =
      RowFactory.create( "String1", defaultBigDecimal, binaryData.getBytes(), address, false, 34L, null, timestamp,
        date );
    Row nullDataRow = RowFactory.create( null, null, null, null, null, null, null, null, null );

    StructType structType = new StructTypeMapper( rowMeta ).schema();
    Dataset<Row> dataset = sparkSession.createDataset( Arrays.asList( dataRow, nullDataRow ), Encoders.row( structType ) );
    when( subscriber.getDatasetInput() ).thenReturn( Optional.of( dataset ) );

    orcOutputSparkOperationSpy.apply( subscriber );

  }

  private org.pentaho.di.engine.api.model.Operation getOperation( Transformation transformation, String id ) {
    return transformation.getOperations().stream()
      .filter( op -> op.getId().equals( id ) )
      .findFirst().orElseThrow( AssertionError::new );
  }
}
