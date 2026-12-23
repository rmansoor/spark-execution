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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.UnmodifiableIterator;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.spi.RowUtil;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.apache.spark.api.java.function.Function;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.engine.model.Transformation;
import org.pentaho.di.trans.TransMeta;

import java.net.URL;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

@RunWith( MockitoJUnitRunner.class )
public class StreamLookupFunctionTest extends BaseSparkTest {
  private static final String STREAM_LOOKUP = "Stream lookup";
  private static final String KTR_FILENAME = "StreamLookupBasic.ktr";
  private static final String DT_STREAM_STEPNAME = "DataGridA";
  private static final String[] DATA_COLUMNS = new String[] { "Mandt", "Benutzer" };
  private static final String[] INFOSTREAM_COLUMNS = new String[] { "B_Mandt", "B_Benutzer", "B_Zusatz" };
  private static final String[] RST_COLUMNS = new String[] { "Mandt", "Benutzer", "B_Zusatz" };

  private TransMeta meta = null;
  private RowMetaInterface rowMeta = null;
  private RowMetaInterface rowMetaInfoStream = null;
  private Operation operation;
  @Mock private MetricsAccumulator metricsAccumulator;

  @Before
  public void before() throws Exception {
    super.before();
    KettleEnvironment.init();

    final URL resource = getClass().getClassLoader().getResource( KTR_FILENAME );
    assertNotNull( resource );
    meta = new TransMeta( resource.getFile() );
    Transformation transformation = (Transformation) TransMetaConverter.convert( meta );

    rowMeta = new RowMeta();
    rowMeta.addValueMeta( new ValueMetaString( DATA_COLUMNS[ 0 ] ) );
    rowMeta.addValueMeta( new ValueMetaString( DATA_COLUMNS[ 1 ] ) );

    rowMetaInfoStream = new RowMeta();
    rowMetaInfoStream.addValueMeta( new ValueMetaString( INFOSTREAM_COLUMNS[ 0 ] ) );
    rowMetaInfoStream.addValueMeta( new ValueMetaString( INFOSTREAM_COLUMNS[ 1 ] ) );
    rowMetaInfoStream.addValueMeta( new ValueMetaString( INFOSTREAM_COLUMNS[ 2 ] ) );

    operation =
      (Operation) transformation.getOperations().stream().filter( op -> op.getId().equals( STREAM_LOOKUP ) )
        .findFirst().orElseThrow( () -> new RuntimeException( "Couldn't find expected lookup step" ) );
  }

  @Test
  public void uniqueKeyScenario() throws Exception {
    Row row = RowFactory.create( "101", "BW" );

    List<Row>
      rowsInfoStream =
      ImmutableList.<Row>builder().add( RowFactory.create( "101", "BW", "Winter1" ) )
        .add( RowFactory.create( "102", "BW", "Winter2" ) )
        .add( RowFactory.create( "103", "BW", "Winter3" ) )
        .add( RowFactory.create( "104", "BW", "Winter4" ) )
        .add( RowFactory.create( "105", "BW", "Winter5" ) ).build();

    Broadcast<List<Row>> infoStream = javaSparkContext.<List<Row>>broadcast( rowsInfoStream );

    Iterator<Row> it = getStreamLookupFlatMapFunction( infoStream ).call( iter( row ) );
    assertTrue( it.hasNext() );
    Row resultRow = it.next();
    assertArrayEquals( RST_COLUMNS, RowUtil.getColumnNames( resultRow ).toArray() );
    Object[] result = Arrays.stream( RowUtil.getObjects( resultRow ) ).filter( Objects::nonNull ).toArray();
    assertArrayEquals( new Object[] { "101", "BW", "Winter1" }, result );
  }


  @Test
  public void noKeyScenario() throws Exception {
    Row row = RowFactory.create( "100", "BW" );

    List<Row>
      rowsInfoStream =
      ImmutableList.<Row>builder().add( RowFactory.create( "100", "BW", "Winter1" ) )
        .add( RowFactory.create( "100", "BW", "Winter2" ) )
        .add( RowFactory.create( "100", "BW", "Winter3" ) )
        .add( RowFactory.create( "100", "BW", "Winter4" ) )
        .add( RowFactory.create( "100", "BW", "Winter5" ) ).build();

    Broadcast<List<Row>> infoStream = javaSparkContext.<List<Row>>broadcast( rowsInfoStream );

    Iterator<Row> it = ( getStreamLookupFlatMapFunction( infoStream ) ).call( iter( row ) );
    assertTrue( it.hasNext() );
    Row resultRow = it.next();
    assertArrayEquals( RST_COLUMNS, RowUtil.getColumnNames( resultRow ).toArray() );
    Object[] result = Arrays.stream( RowUtil.getObjects( resultRow ) ).filter( Objects::nonNull ).toArray();
    assertArrayEquals( new Object[] { "100", "BW", "Winter5" }, result );
  }

  @Test
  public void handleNullScenario() throws Exception {
    Row row = RowFactory.create( "106", "BW" );

    List<Row>
      rowsInfoStream =
      ImmutableList.<Row>builder().add( RowFactory.create( "101", "BW", "Winter1" ) )
        .add( RowFactory.create( "102", "BW", "Winter2" ) )
        .add( RowFactory.create( "103", "BW", "Winter3" ) )
        .add( RowFactory.create( "104", "BW", "Winter4" ) )
        .add( RowFactory.create( "105", "BW", "Winter5" ) ).build();

    Broadcast<List<Row>> infoStream = javaSparkContext.<List<Row>>broadcast( rowsInfoStream );

    Iterator<Row> it = ( getStreamLookupFlatMapFunction( infoStream ) ).call( iter( row ) );
    assertTrue( it.hasNext() );
    Row resultRow = it.next();
    assertArrayEquals( RST_COLUMNS, RowUtil.getColumnNames( resultRow ).toArray() );
    Object[] result = Arrays.stream( RowUtil.getObjects( resultRow ) ).filter( Objects::nonNull ).toArray();
    assertArrayEquals( new Object[] { "106", "BW" }, result );
  }

  private UnmodifiableIterator<Row> iter( Row row ) {
    return ImmutableList.of( row ).iterator();
  }

  private Function<Iterator<Row>, Iterator<Row>> getStreamLookupFlatMapFunction( Broadcast<List<Row>> infoStream ) {
    return new StreamLookupFunction( null, MetaHelper.getStepMeta( operation.getId(), meta ),
      infoStream, DT_STREAM_STEPNAME, metricsAccumulator );
  }
}
