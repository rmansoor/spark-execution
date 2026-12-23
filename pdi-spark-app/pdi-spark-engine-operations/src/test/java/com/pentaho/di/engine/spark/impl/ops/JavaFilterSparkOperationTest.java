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
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.collection.IsIterableContainingInOrder.contains;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class JavaFilterSparkOperationTest extends BaseSparkTest {


  private Row row1 = RowFactory.create( "k1", "v1", 1, 1.1 );
  private Row row2 = RowFactory.create( "k2", "v2", 2, 2.2 );
  private Row row3 = RowFactory.create( "false", "v3", 3, 3.3 );
  private Row row4 = RowFactory.create( "k4", "false", 4, 4.4 );

  @Captor
  private ArgumentCaptor<Dataset<Row>> trueCaptor;

  @Before
  public void before() throws Exception {
    super.before();
    when( pluginRegistry.getOperationFactoryByStepId( "JavaFilter" ) )
      .thenReturn( JavaFilterSparkOperation.factory() );
  }

  @Test
  public void testSimple() throws Exception {

    // 1. Create TransMeta from KTR
    TransMeta transMeta = getTransMeta( "javaFilter.ktr" );

    // 2. Create SparkOperation
    String stepId = "Java filter";
    JavaFilterSparkOperation sparkOperation = createOperation( transMeta, stepId, JavaFilterSparkOperation.factory() );

    // 3. Set Step Input, Execute Apply, & Capture Output
    when( subscriber.getDatasetInput() ).thenReturn( createDataset() );

    Set<SparkOperation> expectedOutputs = new HashSet<>();

    SparkOperation trueOperation = mock( SparkOperation.class );
    SparkOperation falseOperation = mock( SparkOperation.class );

    when( trueOperation.getId() ).thenReturn( "Merge True" );
    when( falseOperation.getId() ).thenReturn( "Merge False" );

    expectedOutputs.add( trueOperation );
    expectedOutputs.add( falseOperation );

    when( subscriber.getExpectedOutputs() ).thenReturn( expectedOutputs );

    sparkOperation.apply( subscriber );


    verify( subscriber, times( 2 ) ).addDatasetOutput( any( SparkOperation.class ), trueCaptor.capture() );
    List<Row> trueResult = trueCaptor.getAllValues().get( 0 ).collectAsList();
    List<Row> falseResult = trueCaptor.getAllValues().get( 1 ).collectAsList();


    // 5. Assert Value in Captor
    List<Row> expectedTrue = Arrays.asList( row1, row2 );
    assertThat( trueResult, hasSize( 2 ) );
    assertThat( trueResult, contains( expectedTrue.toArray() ) );

    List<Row> expectedFalse = Arrays.asList( row3, row4 );
    assertThat( falseResult, hasSize( 2 ) );
    assertThat( falseResult, contains( expectedFalse.toArray() ) );
  }

  private Optional<Dataset<Row>> createDataset() {
    List<StructField> fields = new ArrayList<>();
    fields.add( DataTypes.createStructField( "key", DataTypes.StringType, false ) );
    fields.add( DataTypes.createStructField( "value", DataTypes.StringType, false ) );
    fields.add( DataTypes.createStructField( "myInt", DataTypes.IntegerType, false ) );
    fields.add( DataTypes.createStructField( "myDouble", DataTypes.DoubleType, false ) );
    StructType schema = DataTypes.createStructType( fields );
    Encoder<Row> encoder = Encoders.row( schema );
    return Optional.of( sparkSession.createDataset( Arrays.asList( row1, row2, row3, row4 ), encoder ) );
  }

}
