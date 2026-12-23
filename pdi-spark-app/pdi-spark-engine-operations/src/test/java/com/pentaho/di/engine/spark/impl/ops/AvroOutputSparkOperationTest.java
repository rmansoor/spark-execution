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
import com.google.common.collect.ImmutableSet;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.logger.OperationLogger;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.pentaho.di.core.KettleEnvironment;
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
import org.pentaho.di.trans.steps.avro.output.AvroOutputField;
import org.pentaho.di.trans.steps.avro.output.AvroOutputMetaBase;

import java.math.BigDecimal;
import java.net.Inet4Address;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Date;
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
public class AvroOutputSparkOperationTest extends BaseSparkTest {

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

    AvroOutputMetaBase avroOutputMetaBase = new AvroOutputMetaBase() {
      @Override
      public StepInterface getStep( StepMeta stepMeta, StepDataInterface stepDataInterface, int i, TransMeta transMeta,
                                    Trans trans ) {
        return null;
      }

      @Override public StepDataInterface getStepData() {
        return null;
      }
    };

    List<AvroOutputField> outputFields = new ArrayList<AvroOutputField>();

    AvroOutputField stringField = new AvroOutputField();
    stringField.setPentahoFieldName( "StringField" );
    stringField.setFormatFieldName( "StringField" );
    stringField.setDefaultValue( "MyDefault" );
    stringField.setAllowNull( "Yes" );
    stringField.setFormatType( 2 );

    AvroOutputField bignumberField = new AvroOutputField();
    bignumberField.setPentahoFieldName( "BigNumberField" );
    bignumberField.setFormatFieldName( "BigNumberField" );
    bignumberField.setDefaultValue( "020000: 7f45 4c46 0101 0100 0000 0000 0000 0000  .ELF............" );
    bignumberField.setAllowNull( "Yes" );
    bignumberField.setFormatType( 6 );

    AvroOutputField binaryField = new AvroOutputField();
    binaryField.setPentahoFieldName( "BinaryField" );
    binaryField.setFormatFieldName( "BinaryField" );
    binaryField.setDefaultValue( "5455.77" );
    binaryField.setAllowNull( "Yes" );
    binaryField.setFormatType( 8 );

    AvroOutputField inetAddressField = new AvroOutputField();
    inetAddressField.setPentahoFieldName( "InetAddressField" );
    inetAddressField.setFormatFieldName( "InetAddressField" );
    inetAddressField.setDefaultValue( "www.yahoo.com" );
    inetAddressField.setAllowNull( "Yes" );
    inetAddressField.setFormatType( 10 );

    AvroOutputField booleanField = new AvroOutputField();
    booleanField.setPentahoFieldName( "BooleanField" );
    booleanField.setFormatFieldName( "BooleanField" );
    booleanField.setDefaultValue( "false" );
    booleanField.setAllowNull( "Yes" );
    booleanField.setFormatType( 4 );

    AvroOutputField integerField = new AvroOutputField();
    integerField.setPentahoFieldName( "IntegerField" );
    integerField.setFormatFieldName( "IntegerField" );
    integerField.setDefaultValue( "78" );
    integerField.setAllowNull( "Yes" );
    integerField.setFormatType( 5 );

    AvroOutputField numberField = new AvroOutputField();
    numberField.setPentahoFieldName( "NumberField" );
    numberField.setFormatFieldName( "NumberField" );
    numberField.setDefaultValue( "567567" );
    numberField.setAllowNull( "Yes" );
    numberField.setFormatType( 1 );

    AvroOutputField timestampField = new AvroOutputField();
    timestampField.setPentahoFieldName( "TimestampField" );
    timestampField.setFormatFieldName( "TimestampField" );
    timestampField.setDefaultValue( "11/26/2017 11:11:11" );
    timestampField.setAllowNull( "Yes" );
    timestampField.setFormatType( 9 );

    AvroOutputField dateField = new AvroOutputField();
    dateField.setPentahoFieldName( "DateField" );
    dateField.setFormatFieldName( "DateField" );
    dateField.setDefaultValue( "01/26/2017" );
    dateField.setAllowNull( "Yes" );
    dateField.setFormatType( 3 );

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

    avroOutputMetaBase.setOutputFields( outputFields );

    avroOutputMetaBase = Mockito.spy( avroOutputMetaBase );

    TransMeta transMeta = spy( new TransMeta() );
    when( transMeta.getStepFields( "AvroOuputStepMeta" ) ).thenReturn( testRowMeta );

    StepMeta dataGridStepMeta = new StepMeta();
    dataGridStepMeta.setName( "DataGridStepMeta" );
    dataGridStepMeta.setParentTransMeta( transMeta );
    dataGridStepMeta.setStepMetaInterface( avroOutputMetaBase );

    StepMeta avroOutputStepMeta = new StepMeta();
    avroOutputStepMeta.setName( "AvroOuputStepMeta" );
    avroOutputStepMeta.setParentTransMeta( transMeta );

    avroOutputMetaBase.setParentStepMeta( avroOutputStepMeta );
    avroOutputStepMeta.setStepMetaInterface( avroOutputMetaBase );

    transMeta.addStep( dataGridStepMeta );
    transMeta.addStep( avroOutputStepMeta );
    TransHopMeta transHopMeta = new TransHopMeta();
    transHopMeta.setFromStep( dataGridStepMeta );
    transHopMeta.setToStep( avroOutputStepMeta );
    transHopMeta.setEnabled( true );
    transMeta.addTransHop( transHopMeta );


    Transformation transformation = TransMetaConverter.convert( transMeta );
    SparkEngineContext executionContext = mock( SparkEngineContext.class );
    AvroOutputSparkOperation avroOutputSparkOperation = new AvroOutputSparkOperation( getOperation( transformation,
      "AvroOuputStepMeta" ), transformation, avroOutputStepMeta, javaSparkContext, executionContext );

    AvroOutputSparkOperation avroOutputSparkOperationSpy = spy( avroOutputSparkOperation );

    subscriber = mock( Subscriber.class );
    doAnswer( runRunnable() ).when( subscriber ).registerDriverAction( any( Runnable.class ) );
    when( subscriber.getExpectedOutputs() ).thenReturn( ImmutableSet.of( avroOutputSparkOperationSpy ) );
    when( subscriber.getLogger() ).thenReturn( mock( OperationLogger.class ) );
    when( subscriber.getMetricsAccumulator() ).thenReturn( metricsAccumulator );

    RowMetaInterface rowMeta = MetaHelper.getRowMeta( transMeta, "AvroOuputStepMeta" );

    Calendar calendar = new GregorianCalendar( 1970, 0, 1 );
    Date date = calendar.getTime();
    calendar = new GregorianCalendar( 1971, 0, 1 );
    Date timestamp = calendar.getTime();
    String binaryData = new String( "000000: 7f45 4c46 0101 0100 0000 0000 0000 0000  .ELF............" );
    BigDecimal defaultBigDecimal = new BigDecimal( "345345" );
    Inet4Address address = (Inet4Address) Inet4Address.getByName( "127.0.0.1" );

    Row dataRow = new KettleRow( rowMeta,
      new Object[] { "String1", defaultBigDecimal, binaryData.getBytes(), address, false, 34, null, date, timestamp } );
    Row nullDataRow = new KettleRow( rowMeta, new Object[] { null, null, null, null, null, null, null, null, null } );


    Dataset<Row> rowDataset =
      sparkSession.createDataset( javaSparkContext.parallelize( ImmutableList.of( dataRow, nullDataRow ) ).rdd(),
        Encoders.javaSerialization( Row.class ) );
    when( subscriber.getDatasetInput() ).thenReturn( Optional.of( rowDataset ) );

    avroOutputSparkOperationSpy.apply( subscriber );
  }

  private org.pentaho.di.engine.api.model.Operation getOperation( Transformation transformation, String id ) {
    return transformation.getOperations().stream()
      .filter( op -> op.getId().equals( id ) )
      .findFirst().orElseThrow( AssertionError::new );
  }
}
