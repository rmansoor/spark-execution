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

import com.pentaho.di.engine.spark.api.Subscriber;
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
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;

@RunWith( MockitoJUnitRunner.class )
public class SparkTunerTest {
  private static final String SPARK_PROPERTIES_LABEL = "sparkTuningParameters";
  private static final String OUTPUT_REPARTITION_NUMBER = "num.output.partitions";
  private static final String OUTPUT_COALESCE = "output.coalesce";
  @Mock
  Subscriber subscriber;
  private StepMeta stubStepMeta;
  private Dataset<Row> stubDataset;
  private SparkSession sparkSession;

  @Before
  public void setup() {
    sparkSession = PdiSparkEngineOpsTestUtil.configureWithDefaults( SparkSession.builder() )
        .master( "local[*]" )
        .appName( this.getClass().getSimpleName() )
      .getOrCreate();
    stubStepMeta = new StepMeta();
    stubStepMeta.setParentTransMeta( new TransMeta() );
    stubDataset = getStubDataset();
  }

  @After
  public void tearDown() throws IOException {
    PdiSparkEngineOpsTestUtil.close( sparkSession, null );
    sparkSession = null;
  }

  @Test
  public void testCoalesce() {
    assertEquals( 10, stubDataset.queryExecution().toRdd().getNumPartitions() );

    stubStepMeta.setAttributes( SPARK_PROPERTIES_LABEL, getStubCoalesceSparkMap() );

    Dataset<Row> ds = SparkTuner.applyRepartitioning( subscriber, stubStepMeta, stubDataset );

    assertEquals( 5, ds.queryExecution().toRdd().getNumPartitions() );
  }

  @Test
  public void testRepartition() {
    assertEquals( 10, stubDataset.queryExecution().toRdd().getNumPartitions() );

    stubStepMeta.setAttributes( SPARK_PROPERTIES_LABEL, getStubRepartitionSparkMap() );

    Dataset<Row> ds = SparkTuner.applyRepartitioning( subscriber, stubStepMeta, stubDataset );

    assertEquals( 15, ds.queryExecution().toRdd().getNumPartitions() );
  }

  private Dataset<Row> getStubDataset() {
    StructField[] structFields = new StructField[] {
      new StructField( "intColumn", DataTypes.IntegerType, true, Metadata.empty() ),
      new StructField( "stringColumn", DataTypes.StringType, true, Metadata.empty() )
    };

    StructType structType = new StructType( structFields );

    List<Row> rows = new ArrayList<>();
    rows.add( RowFactory.create( 1, "v_1" ) );
    rows.add( RowFactory.create( 2, "v_2" ) );

    return sparkSession.createDataFrame( rows, structType ).repartition( 10 );
  }

  private Map<String, String> getStubCoalesceSparkMap() {
    return new HashMap<String, String>() {
      {
        put( OUTPUT_REPARTITION_NUMBER, "5" );
        put( OUTPUT_COALESCE, "true" );
      }
    };
  }

  private Map<String, String> getStubRepartitionSparkMap() {
    return new HashMap<String, String>() {
      {
        put( OUTPUT_REPARTITION_NUMBER, "15" );
      }
    };
  }
}
