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

import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoder;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.pentaho.di.trans.TransMeta;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.collection.IsIterableContainingInOrder.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class JoinRowsSparkOperationTest extends BaseSparkTest {

  @Captor
  private ArgumentCaptor<Dataset<Row>> outputCaptor;

  // TODO This is a little wonky; if we can stop mocking that would be great . . . if not can we move this into super
  //  class for ease of use
  @Before
  public void before() throws Exception {
    super.before();
    when( pluginRegistry.getOperationFactoryByStepId( "JoinRows" ) )
      .thenReturn( JoinRowsSparkOperation.factory() );
  }

  @Test
  public void testSimple() throws Exception {

    // 1. Create TransMeta from KTR
    TransMeta transMeta = getTransMeta( "joinRows.ktr" );

    // 2. Create SparkOperation
    String stepId = "Simple";
    JoinRowsSparkOperation sparkOperation = createOperation( transMeta, stepId, JoinRowsSparkOperation.factory() );

    // 3. Set Step Input, Execute Apply, & Capture Output
    Map<SparkOperation, Dataset<Row>> map = new HashMap<>();
    map.put( mockSparkOperation( "X1" ), createDatasetSimple( "X" ) );
    map.put( mockSparkOperation( "Y1" ), createDatasetSimple( "Y" ) );
    map.put( mockSparkOperation( "Z1" ), createDatasetSimple( "Z" ) );
    when( subscriber.getDatasetInputs() ).thenReturn( map );
    sparkOperation.apply( subscriber );
    verify( subscriber ).setDatasetOutput( outputCaptor.capture() );

    // 5. Assert Value in Captor
    List<Row> result = outputCaptor.getValue().collectAsList();
    List<Row> expected = Arrays.asList(
      RowFactory.create( 0, 0, 0 ),
      RowFactory.create( 0, 0, 1 ),
      RowFactory.create( 0, 1, 0 ),
      RowFactory.create( 0, 1, 1 ),
      RowFactory.create( 1, 0, 0 ),
      RowFactory.create( 1, 0, 1 ),
      RowFactory.create( 1, 1, 0 ),
      RowFactory.create( 1, 1, 1 )
    );

    assertThat( result, hasSize( 8 ) );
    assertThat( result, contains( expected.toArray() ) );
  }

  @Test
  public void testComplex() throws Exception {

    // 1. Create TransMeta from KTR
    TransMeta transMeta = getTransMeta( "joinRows.ktr" );

    // 2. Create SparkOperation
    String stepId = "Complex";
    JoinRowsSparkOperation sparkOperation = createOperation( transMeta, stepId, JoinRowsSparkOperation.factory() );

    // 3. Set Step Input, Execute Apply, & Capture Output
    Map<SparkOperation, Dataset<Row>> map = new HashMap<>();
    List<Row> xRows = Arrays.asList( RowFactory.create( "A", 0 ), RowFactory.create( "B", 1 ) );
    List<Row> yRows = Arrays.asList( RowFactory.create( "C", 2 ), RowFactory.create( "D", 3 ) );
    List<Row> zRows = Arrays.asList( RowFactory.create( "E", 4 ), RowFactory.create( "F", 5 ) );
    // NOTE:  Adding Operations out of order to ensure ordering based off of hops works.
    map.put( mockSparkOperation( "Z2" ), createDatasetComplex( "ZLabel", "Z", zRows ) );
    map.put( mockSparkOperation( "X2" ), createDatasetComplex( "XLabel", "X", xRows ) );
    map.put( mockSparkOperation( "Y2" ), createDatasetComplex( "YLabel", "Y", yRows ) );
    when( subscriber.getDatasetInputs() ).thenReturn( map );
    sparkOperation.apply( subscriber );
    verify( subscriber ).setDatasetOutput( outputCaptor.capture() );

    // 5. Assert Value in Captor
    List<Row> result = outputCaptor.getValue().collectAsList();
    List<Row> expected = Arrays.asList(
      RowFactory.create( "A", 0, "C", 2, "E", 4 ),
      RowFactory.create( "A", 0, "C", 2, "F", 5 ),
      RowFactory.create( "A", 0, "D", 3, "E", 4 ),
      RowFactory.create( "A", 0, "D", 3, "F", 5 ),
      RowFactory.create( "B", 1, "C", 2, "E", 4 ),
      RowFactory.create( "B", 1, "C", 2, "F", 5 ),
      RowFactory.create( "B", 1, "D", 3, "E", 4 ),
      RowFactory.create( "B", 1, "D", 3, "F", 5 )
    );

    assertThat( result, hasSize( 8 ) );
    assertThat( result, contains( expected.toArray() ) );
  }

  @Test
  public void testComplex2() throws Exception {

    // 1. Create TransMeta from KTR
    TransMeta transMeta = getTransMeta( "joinRows.ktr" );

    // 2. Create SparkOperation
    String stepId = "Complex 2";
    JoinRowsSparkOperation sparkOperation = createOperation( transMeta, stepId, JoinRowsSparkOperation.factory() );

    // 3. Set Step Input, Execute Apply, & Capture Output
    Map<SparkOperation, Dataset<Row>> map = new HashMap<>();
    List<Row> xRows =
      Arrays.asList( RowFactory.create( "A", 0 ), RowFactory.create( "A", 1 ), RowFactory.create( "BX", 2 ),
        RowFactory.create( "BX", 3 ) );
    List<Row> yRows =
      Arrays.asList( RowFactory.create( "A", 0 ), RowFactory.create( "A", 1 ), RowFactory.create( "BY", 2 ),
        RowFactory.create( "BY", 3 ) );
    List<Row> zRows =
      Arrays.asList( RowFactory.create( "A", 0 ), RowFactory.create( "A", 1 ), RowFactory.create( "BZ", 2 ),
        RowFactory.create( "BZ", 3 ) );
    map.put( mockSparkOperation( "X3" ), createDatasetComplex( "XLabel", "X", xRows ) );
    map.put( mockSparkOperation( "Y3" ), createDatasetComplex( "YLabel", "Y", yRows ) );
    map.put( mockSparkOperation( "Z3" ), createDatasetComplex( "ZLabel", "Z", zRows ) );
    when( subscriber.getDatasetInputs() ).thenReturn( map );
    sparkOperation.apply( subscriber );
    verify( subscriber ).setDatasetOutput( outputCaptor.capture() );

    // 5. Assert Value in Captor
    List<Row> result = outputCaptor.getValue().collectAsList();
    List<Row> expected = Arrays.asList(
      RowFactory.create( "BX", 2, "BY", 2, "BZ", 2 ),
      RowFactory.create( "BX", 2, "BY", 2, "BZ", 3 ),
      RowFactory.create( "BX", 2, "BY", 3, "BZ", 2 ),
      RowFactory.create( "BX", 2, "BY", 3, "BZ", 3 ),
      RowFactory.create( "BX", 3, "BY", 2, "BZ", 2 ),
      RowFactory.create( "BX", 3, "BY", 2, "BZ", 3 ),
      RowFactory.create( "BX", 3, "BY", 3, "BZ", 2 ),
      RowFactory.create( "BX", 3, "BY", 3, "BZ", 3 )
    );
    assertThat( result, hasSize( 8 ) );
    assertThat( result, contains( expected.toArray() ) );

  }

  @Test
  public void testComplex3() throws Exception {

    // 1. Create TransMeta from KTR
    TransMeta transMeta = getTransMeta( "joinRows.ktr" );

    // 2. Create SparkOperation
    String stepId = "Complex 3";
    JoinRowsSparkOperation sparkOperation = createOperation( transMeta, stepId, JoinRowsSparkOperation.factory() );

    // 3. Set Step Input, Execute Apply, & Capture Output
    Map<SparkOperation, Dataset<Row>> map = new HashMap<>();
    List<Row> xRows =
      Arrays.asList( RowFactory.create( "A", 0 ), RowFactory.create( "A", 1 ), RowFactory.create( "BX", 2 ),
        RowFactory.create( "BX", 3 ) );
    List<Row> yRows =
      Arrays.asList( RowFactory.create( "A", 0 ), RowFactory.create( "A", 1 ), RowFactory.create( "BY", 2 ),
        RowFactory.create( "BY", 3 ) );
    List<Row> zRows =
      Arrays.asList( RowFactory.create( "A", 0 ), RowFactory.create( "A", 1 ), RowFactory.create( "BZ", 2 ),
        RowFactory.create( "BZ", 3 ) );
    map.put( mockSparkOperation( "X4" ), createDatasetComplex( "XLabel", "X", xRows ) );
    map.put( mockSparkOperation( "Y4" ), createDatasetComplex( "YLabel", "Y", yRows ) );
    map.put( mockSparkOperation( "Z4" ), createDatasetComplex( "ZLabel", "Z", zRows ) );
    when( subscriber.getDatasetInputs() ).thenReturn( map );
    sparkOperation.apply( subscriber );
    verify( subscriber ).setDatasetOutput( outputCaptor.capture() );

    // 5. Assert Value in Captor
    List<Row> result = outputCaptor.getValue().collectAsList();
    assertThat( result, hasSize( 56 ) );
  }

  private SparkOperation mockSparkOperation( String id ) {
    SparkOperation sparkOperation = mock( SparkOperation.class );
    when( sparkOperation.getId() ).thenReturn( id );
    return sparkOperation;
  }

  private Dataset<Row> createDatasetSimple( String valueField ) {
    List<StructField> fields = new ArrayList<>();
    fields.add( DataTypes.createStructField( valueField, DataTypes.IntegerType, false ) );
    StructType schema = DataTypes.createStructType( fields );
    Encoder<Row> encoder = Encoders.row( schema );
    Row row0 = RowFactory.create( 0 );
    Row row1 = RowFactory.create( 1 );
    return sparkSession.createDataset( Arrays.asList( row0, row1 ), encoder );
  }

  private Dataset<Row> createDatasetComplex( String labelField, String valueField, List<Row> rows ) {
    List<StructField> fields = new ArrayList<>();
    fields.add( DataTypes.createStructField( labelField, DataTypes.StringType, false ) );
    fields.add( DataTypes.createStructField( valueField, DataTypes.IntegerType, false ) );
    StructType schema = DataTypes.createStructType( fields );
    Encoder<Row> encoder = Encoders.row( schema );
    return sparkSession.createDataset( rows, encoder );
  }

}
