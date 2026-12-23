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

package com.pentaho.di.engine.spark.spi;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.Runnables;
import com.pentaho.di.engine.spark.api.SparkMapFunctionException;
import com.pentaho.di.engine.spark.impl.accumulators.CustomCollectionAccumulator;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.listeners.LoggingToAccumAdapter;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.engine.spark.util.SerializableStepMeta;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import io.reactivex.functions.Action;
import io.reactivex.functions.Function;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.hamcrest.Description;
import org.hamcrest.TypeSafeMatcher;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelFactory;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaInteger;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.di.engine.api.reporting.LogEntry;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.BaseStep;
import org.pentaho.di.trans.step.RowHandler;
import org.pentaho.di.trans.step.StepDataInterface;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.step.StepMetaInterface;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.emptyIterable;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.sameInstance;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.anyLong;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class KettleStepFunctionTest {

  public static final String NAME = "test step";
  public static final int INPUT_SIZE = 100;
  @Mock StepMeta stepMeta;
  @Mock TransMeta transMeta;
  @Mock BaseStep step;
  @Mock StepMetaInterface smi;
  @Mock StepDataInterface sdi;
  private KettleStepFunction kettleStepFunction;
  private Action init;
  private Function<RowHandler, Boolean> processRows;
  private RowMetaInterface rowMeta;

  private static <S, T> void captureProperty( S subject, Class<T> type,
                                              Function<S, T> getter, BiConsumer<S, T> setter ) throws Exception {
    AtomicReference<T> value = new AtomicReference<>();
    setter.accept( doAnswer( invocation -> {
      value.set( type.cast( invocation.getArguments()[ 0 ] ) );
      return null;
    } ).when( subject ), any( type ) );
    when( getter.apply( subject ) ).then( invocation -> {
      T actual = value.get();
      assertNotNull( actual );
      return actual;
    } );
  }

  @Before
  public void setUp() throws Exception {
    KettleEnvironment.init();
    lenient().when( transMeta.findStep( NAME ) ).thenReturn( stepMeta );
    when( stepMeta.getName() ).thenReturn( NAME );
    when( stepMeta.getParentTransMeta() ).thenReturn( transMeta );
    when( stepMeta.getStepMetaInterface() ).thenReturn( smi );
    when( smi.getStepData() ).thenReturn( sdi );
    when( smi.getStep( same( stepMeta ), same( sdi ), anyInt(), same( transMeta ), any() ) ).thenReturn( step );

    when( transMeta.getPrevStepFields( NAME ) ).thenReturn( getTestRowMeta() );
    ValueMetaInterface valueMeta = new ValueMetaString( "id" );
    rowMeta = new RowMeta();
    rowMeta.setValueMetaList( Arrays.asList( valueMeta ) );
    when( transMeta.getStepFields( any( StepMeta.class ) ) ).thenReturn( rowMeta );

    captureProperty( step, StepMetaInterface.class, BaseStep::getStepMetaInterface, BaseStep::setStepMetaInterface );
    captureProperty( step, StepDataInterface.class, BaseStep::getStepDataInterface, BaseStep::setStepDataInterface );
    captureProperty( step, RowMetaInterface.class, BaseStep::getInputRowMeta, BaseStep::setInputRowMeta );
    captureProperty( step, RowHandler.class, BaseStep::getRowHandler, BaseStep::setRowHandler );

    kettleStepFunction = new KettleStepFunction( "uuid", stepMeta );

    kettleStepFunction.setMetricsAccumulator( mock( MetricsAccumulator.class ) );
    kettleStepFunction.setOperationLogger( mock( FunctionLogger.class ) );
    kettleStepFunction.setTransLogger( mock( FunctionLogger.class ) );

    init = Runnables::doNothing;
    when( step.init( smi, sdi ) ).then( invocation -> {
      init.run();
      verify( step, atLeastOnce() ).initializeVariablesFrom( transMeta );
      lenient().when( step.processRow( smi, sdi ) ).then( processRow -> processRows.apply( step.getRowHandler() ) );
      return true;
    } );
    processRows = rowHandler -> false;
  }

  public RowMeta getTestRowMeta() {
    final RowMeta testRowMeta = new RowMeta();
    testRowMeta.addValueMeta( new ValueMetaString( "id" ) );
    return testRowMeta;
  }

  private Stream<KettleRow> generateInput() {
    List<StructField> fields = Arrays.asList( DataTypes.createStructField( "id", DataTypes.StringType, true ) );
    StructType structType = DataTypes.createStructType( fields );
    return Stream.generate( UUID::randomUUID ).limit( INPUT_SIZE )
      .map( uuid -> new KettleRow( structType, new Object[] { uuid.toString() } ) );
  }

  @Test
  public void consumingStep() throws Exception {
    Iterator<Row> input = generateInput().map( Row.class::cast ).iterator();

    // Keep processing rows until none left
    processRows = rowHandler -> rowHandler.getRow() != null;
    ImmutableList<Row> output = ImmutableList.copyOf( kettleStepFunction.call( input ) );

    assertTrue( output.isEmpty() );
    assertFalse( input.hasNext() );
  }

  @Test
  public void cachingStructType() {
    Iterator<Row> input = generateInput().map( Row.class::cast ).iterator();

    // Keep processing rows until none left
    processRows = rowHandler -> rowHandler.getRow() != null;

    assertNull( kettleStepFunction.structType );
    assertNull( kettleStepFunction.structTypeMapper );
    kettleStepFunction.call( input );
    StructType storeStructType = kettleStepFunction.structType;
    StructTypeMapper storeStructTypeMapper = kettleStepFunction.structTypeMapper;
    assertNotNull( storeStructType );
    assertNotNull( storeStructTypeMapper );

    kettleStepFunction.call( input );
    assertSame( storeStructType, kettleStepFunction.structType );
    assertSame( storeStructTypeMapper, kettleStepFunction.structTypeMapper );
  }

  @Test
  public void oneToOne() throws Exception {
    // Added an additional value since size is being calculated
    List<ValueMetaInterface> valueMetaList = new ArrayList<>( rowMeta.getValueMetaList() );
    valueMetaList.add( new ValueMetaInteger( "size" ) );
    rowMeta.setValueMetaList( valueMetaList );
    List<Row> input = generateInput().collect( Collectors.toList() );

    // Generate one row for each input
    AtomicReference<RowMetaInterface> outputMetaRef = new AtomicReference<>();
    processRows = rowHandler -> {
      Object[] row = rowHandler.getRow();
      if ( row == null ) {
        return false;
      }

      RowMetaInterface inputMeta = step.getInputRowMeta();
      RowMetaInterface outputMeta = outputMetaRef.updateAndGet( rowMeta -> {
        if ( rowMeta == null ) {
          rowMeta = inputMeta.clone();
          rowMeta.addValueMeta( new ValueMetaInteger( "size" ) );
        }
        return rowMeta;
      } );

      String uuid = inputMeta.getString( row, 0 );
      rowHandler.putRow( outputMeta, new Object[] { uuid, (long) uuid.length() } );

      return true;
    };
    ImmutableList<Row> output = ImmutableList.copyOf( kettleStepFunction.call( input.iterator() ) );

    assertEquals( input.size(), output.size() );
    assertThat( output, everyItem( new TypeSafeMatcher<Row>() {
      @Override public void describeTo( Description description ) {
        description.appendText( "Row with string and string.length()" );
      }

      @Override protected boolean matchesSafely( Row item ) {
        Object[] data = RowUtil.getObjects( item );
        return Objects.equals( (long) String.valueOf( data[ 0 ] ).length(), data[ 1 ] );
      }
    } ) );
  }

  @Test
  public void oneToMany() throws Exception {
    List<Row> input = generateInput().collect( Collectors.toList() );

    // Keep processing rows until none left
    processRows = rowHandler -> {
      Object[] row = rowHandler.getRow();
      if ( row == null ) {
        return false;
      }
      RowMetaInterface inputMeta = step.getInputRowMeta();
      int half = row.length / 2;
      String string = inputMeta.getString( row, 0 );
      rowHandler.putRow( inputMeta, new Object[] { string.substring( 0, half ) } );
      rowHandler.putRow( inputMeta, new Object[] { string.substring( half, string.length() ) } );
      return true;
    };
    ImmutableList<Row> output = ImmutableList.copyOf( kettleStepFunction.call( input.iterator() ) );

    assertEquals( 2 * input.size(), output.size() );
  }

  @Test
  public void batching() throws Exception {
    List<Row> input = generateInput().collect( Collectors.toList() );

    // Keep processing rows until none left
    RowMeta outputMeta = new RowMeta();
    outputMeta.addValueMeta( new ValueMetaInteger( "count" ) );
    AtomicLong count = new AtomicLong();
    processRows = rowHandler -> {
      if ( rowHandler.getRow() != null ) {
        count.incrementAndGet();
        return true;
      } else {
        rowHandler.putRow( outputMeta, new Object[] { count.get() } );
        return false;
      }
    };
    ImmutableList<Row> output = ImmutableList.copyOf( kettleStepFunction.call( input.iterator() ) );

    Row expected = new KettleRow( outputMeta, new Object[] { (long) input.size() } );
    assertThat( output, contains( equalTo( expected ) ) );
  }

  @Test
  public void runOnDriver() throws Exception {

    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta( new ValueMetaString( "key" ) );

    List<Row> input = generateInput().collect( Collectors.toList() );
    AtomicReference<Iterator<Row>> generator = new AtomicReference<>();
    init = () -> generator.compareAndSet( null, input.iterator() );
    processRows = rowHandler -> {
      Iterator<Row> iterator = Objects.requireNonNull( generator.get() );
      if ( iterator.hasNext() ) {
        Row row = iterator.next();
        rowHandler.putRow( rowMeta, RowUtil.getObjects( row ) );
        return true;
      }
      return false;
    };

    List<Row> output = kettleStepFunction.runOnDriver();
    assertThat( output, equalTo( input ) );
    // Verify that generator is depleted
    assertThat( (Iterable<Row>) generator::get, emptyIterable() );
  }

  @Test
  public void logErrorRows() throws Exception {
    KettleStepFunction.logChannelFactory = mock( LogChannelFactory.class );
    LogChannel logChannel = mock( LogChannel.class );
    lenient().when( KettleStepFunction.logChannelFactory.create( KettleStepFunction.class ) ).thenReturn( logChannel );

    final String message = "expected error";
    processRows = rowHandler -> {
      Object[] row = rowHandler.getRow();
      rowHandler.putError( step.getInputRowMeta(), row, 0, message, "", "" );

      return false;
    };

    Iterator<Row> input = generateInput().map( Row.class::cast ).iterator();
    try {
      kettleStepFunction.call( input ).hasNext();
    } catch ( RuntimeException e ) {
      assertThat( e.getMessage(), containsString( message ) );
    }
  }

  @Test
  public void dispose() throws Exception {
    Iterator<Row> input = generateInput().map( Row.class::cast ).iterator();
    ImmutableList<Row> output = ImmutableList.copyOf( kettleStepFunction.call( input ) );
    assertTrue( output.isEmpty() );
    verify( step, times( 1 ) ).dispose( smi, sdi );
  }

  @Test
  public void configuration() throws Exception {
    assertThat( kettleStepFunction.getConfig(), hasEntry(
      equalTo( "KettleStepFunction-stepMeta" ),
      instanceOf( SerializableStepMeta.class ) )
    );
    assertThat( kettleStepFunction.getConfig(), hasEntry(
      equalTo( "KettleStepFunction-metricsAccumulator" ),
      instanceOf( MetricsAccumulator.class ) )
    );
    assertThat( kettleStepFunction.getConfig(), hasEntry(
      equalTo( "KettleStepFunction-transLogger" ),
      instanceOf( FunctionLogger.class ) )
    );
    assertThat( kettleStepFunction.getConfig(), hasEntry(
      equalTo( "KettleStepFunction-operationLogger" ),
      instanceOf( FunctionLogger.class ) )
    );

    SerializableStepMeta delegate = mock( SerializableStepMeta.class );
    when( delegate.getStepMeta() ).thenReturn( mock( StepMeta.class ) );

    kettleStepFunction.setConfig( ImmutableMap.of( "KettleStepFunction-stepMeta", delegate ) );
    assertThat( kettleStepFunction.getStepMeta(), sameInstance( delegate.getStepMeta() ) );
  }

  @Test
  public void testLoggingAccumulatorSet() {
    // verify that a previously set accumulator is preserved.
    CustomCollectionAccumulator<LogEntry> accumulator = mock( CustomCollectionAccumulator.class );
    LoggingToAccumAdapter loggingToAccumAdapter = new LoggingToAccumAdapter();
    loggingToAccumAdapter.addAccumulator( "operationID", accumulator );
    assertThat( loggingToAccumAdapter.getAccumulator( "operationID" ),
      is( accumulator ) );

    kettleStepFunction.operationLogger = new FunctionLogger( mock( CustomCollectionAccumulator.class ) );
    loggingToAccumAdapter.addAccumulator( NAME, null );
    kettleStepFunction.call( Collections.emptyIterator() );
    assertNull( loggingToAccumAdapter.getAccumulator( NAME ) );
  }

  @Test
  public void testStepMetaId() {
    assertEquals( stepMeta, kettleStepFunction.getStepMeta() );
  }

  @Test
  public void testMetricsAccumulateErrors() {
    List<Row> input = generateInput().collect( Collectors.toList() );
    when( step.getErrors() ).thenCallRealMethod();
    doCallRealMethod().when( step ).setErrors( anyLong() );
    when( step.isStopped() ).thenReturn( true );

    processRows = rowHandler -> {
      step.setErrors( 1 );
      return true;
    };
    ImmutableList.copyOf( kettleStepFunction.call( input.iterator() ) );
    verify( kettleStepFunction.metricsAccumulator ).addRowError();
  }

  @Test
  public void failedInitFailsTrans() {
    Mockito.reset( step );
    lenient().when( step.init( smi, sdi ) ).thenReturn( false );
    when( step.getStepname() ).thenReturn( "Python" );
    Iterator<Row> input = generateInput().map( Row.class::cast ).iterator();
    try {
      ImmutableList.copyOf( kettleStepFunction.call( input ) );
    } catch ( SparkMapFunctionException e ) {
      assertEquals(
        BaseMessages.getString( "org.pentaho.di.trans", "Trans.Log.StepFailedToInit", "Python" ),
        e.getCause().getMessage() );
      return;
    }
    fail( "should have got exception" );
  }
}
