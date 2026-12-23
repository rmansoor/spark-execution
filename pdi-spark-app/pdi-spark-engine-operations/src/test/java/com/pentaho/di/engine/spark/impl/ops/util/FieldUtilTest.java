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

package com.pentaho.di.engine.spark.impl.ops.util;

import com.pentaho.di.engine.spark.impl.test.PdiSparkEngineOpsTestUtil;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.junit.MockitoJUnitRunner;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

@RunWith( MockitoJUnitRunner.class )
public class FieldUtilTest {
  Dataset<Row> dataset;
  SparkSession sparkSession;

  @Before
  public void setup() {
    sparkSession = PdiSparkEngineOpsTestUtil.configureWithDefaults( SparkSession.builder() )
        .master( "local[*]" )
        .appName( this.getClass().getSimpleName() )
      .getOrCreate();

    dataset = createDataset();
  }

  @After
  public void teardown() throws IOException {
    PdiSparkEngineOpsTestUtil.close( sparkSession, null );
    sparkSession = null;
  }

  @Test
  public void testRemoveUnusedFields() {
    String[] usedFields = new String[] { "key" };

    Dataset<Row> datasetUnderTest = FieldUtil.removeUnusedFields( dataset, usedFields );

    assertEquals( 1, datasetUnderTest.schema().fieldNames().length );
    assertTrue( Arrays.stream( datasetUnderTest.schema().fieldNames() ).anyMatch( field -> field.equals( "key" ) ) );
    assertFalse( Arrays.stream( datasetUnderTest.schema().fieldNames() ).anyMatch( field -> field.equals( "value" ) ) );
  }

  private Dataset<Row> createDataset() {

    StructField[] fields = new StructField[] {
      new StructField( "key", DataTypes.StringType, true, Metadata.empty() ),
      new StructField( "value", DataTypes.StringType, true, Metadata.empty() )
    };

    StructType structType = new StructType( fields );

    List<Row> rows = new ArrayList<Row>() {{
      add( RowFactory.create( "1", "one" ) );
      add( RowFactory.create( "2", "two" ) );
    }};

    return sparkSession.createDataFrame( rows, structType );
  }
}
