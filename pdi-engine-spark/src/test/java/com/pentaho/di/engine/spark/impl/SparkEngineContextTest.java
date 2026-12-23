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

package com.pentaho.di.engine.spark.impl;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import com.pentaho.di.engine.spark.api.SparkOperationResolver;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.listeners.LoggingToAccumAdapter;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.di.engine.api.model.Transformation;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.verify;
import static org.pentaho.di.core.util.Assert.assertNotNull;

@RunWith( MockitoJUnitRunner.class )
public class SparkEngineContextTest extends BaseSparkTest {
  private SparkEngineContext sparkEngineContext;
  private Transformation subTransformation2;
  private String subTransPath2;

  @Mock private JavaStreamingContext streamingContext;
  @Mock private SparkConf sparkConf;
  @Mock private SparkEngine sparkEngine;
  @Mock private SparkOperationResolver resolver;
  private Map<String, MetricsAccumulator> metricAccumulators = Maps.newHashMap();
  private JavaRDD<Row> javaRDD;
  private JavaRDD<Row> javaRDD2;
  private Dataset<Row> dataset;
  private Dataset<Row> dataset2;

  @Before public void setup() {
    Transformation transformation = new org.pentaho.di.engine.model.Transformation( "test" );
    String subTransPath1 = "/path/to/subtrans1/";
    Transformation subTransformation1 = new org.pentaho.di.engine.model.Transformation( "subtranstest1" );
    subTransPath2 = "/path/to/subtrans2/";
    subTransformation2 = new org.pentaho.di.engine.model.Transformation( "subtranstest2" );
    HashMap<String, Transformation> subTransformations = new HashMap<>();
    subTransformations.put( subTransPath1, subTransformation1 );
    subTransformations.put( subTransPath2, subTransformation2 );

    transformation.setConfig( ImmutableMap.of( TransMetaConverter.TRANS_META_CONF_KEY, "<xml></xml>",
      "SubTransformations", subTransformations ) );

    Map<String, Object> environment = new HashMap<>();
    environment.put( "${Internal.Entry.Current.Directory}", "file:///home/AEL" );

    sparkEngineContext =
      new SparkEngineContext( sparkEngine, transformation, null, resolver, metricAccumulators );
    sparkEngineContext.setEnvironment( environment );

    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta( new ValueMetaString( "uuid" ) );
    javaRDD = Stream.generate( UUID::randomUUID ).limit( 5 )
      .map( uuid -> new KettleRow( rowMeta, new Object[] { uuid.toString() } ) )
      .collect( parallelize() );

    javaRDD2 = Stream.generate( UUID::randomUUID ).limit( 5 )
      .map( uuid -> new KettleRow( rowMeta, new Object[] { uuid.toString() } ) )
      .collect( parallelize() );


    dataset = sparkSession.createDataset( javaRDD.rdd(), Encoders.javaSerialization( Row.class ) );
    dataset2 = sparkSession.createDataset( javaRDD.rdd(), Encoders.javaSerialization( Row.class ) );
  }

  @Test public void testLoggingAccumulatorIsSet() {
    LoggingToAccumAdapter loggingToAccumAdapter = sparkEngineContext.getLoggingToAccumAdapter();
    assertNotNull( loggingToAccumAdapter.getTransLoggingAccumulator() );
  }

  @Test
  public void testCreateSubtransContext() {
    SparkEngineContext subTransContext = sparkEngineContext.createSubTransContext( subTransPath2 );
    assertEquals( subTransformation2, subTransContext.getTransformation() );
    assertEquals( sparkEngine, subTransContext.getEngine() );
    assertEquals( resolver, subTransContext.getResolver() );
    assertEquals( 1, subTransContext.getEnvironment().size() );
    assertSame( metricAccumulators, subTransContext.metricsAccumulators );
  }

  @Test public void stopTransformationStopsRegisteredStreamingContexts() {
    sparkEngineContext.registerStreamingContext( streamingContext );
    sparkEngineContext.stopTransformation();
    verify( streamingContext ).stop( false, false );
  }

  @Test public void testMappings() {
    Map<String, Map<String, String>> mappings = new HashMap<>();

    Map<String, String> mappingForInput1 = new HashMap<>();
    mappingForInput1.put( "columnA", "newColumnNameA" );
    mappingForInput1.put( "columnB", "newColumnNameB" );

    Map<String, String> mappingForInput2 = new HashMap<>();
    mappingForInput2.put( "columnC", "newColumnNameC" );


    Map<String, String> mappingForOutput1 = new HashMap<>();
    mappingForOutput1.put( "columnD", "newColumnNameD" );
    mappingForOutput1.put( "columnE", "newColumnNameE" );

    // test no mapping has been set
    assertNull( sparkEngineContext.getMapping( "mappingInput1" ) );
    assertNull( sparkEngineContext.getMapping( "mappingInput2" ) );
    assertNull( sparkEngineContext.getMapping( "mappingOutput1" ) );
    assertNull( sparkEngineContext.getMapping( "mappingOutput2" ) );

    // add mapping for mappingInput1
    mappings.put( "mappingInput1", mappingForInput1 );
    sparkEngineContext.addMapping( mappings );

    assertNotNull( sparkEngineContext.getMapping( "mappingInput1" ) );
    assertSame( sparkEngineContext.getMapping( "mappingInput1" ), mappingForInput1 );
    assertNull( sparkEngineContext.getMapping( "mappingInput2" ) );
    assertNull( sparkEngineContext.getMapping( "mappingOutput1" ) );
    assertNull( sparkEngineContext.getMapping( "mappingOutput2" ) );

    // add all mapping
    mappings.put( "mappingInput1", null );
    mappings.put( "mappingInput2", mappingForInput2 );
    mappings.put( "mappingOutput1", mappingForOutput1 );
    mappings.put( "mappingOutput2", null );
    sparkEngineContext.addMapping( mappings );

    assertNull( sparkEngineContext.getMapping( "mappingInput1" ) );
    assertNotNull( sparkEngineContext.getMapping( "mappingInput2" ) );
    assertSame( sparkEngineContext.getMapping( "mappingInput2" ), mappingForInput2 );
    assertNotNull( sparkEngineContext.getMapping( "mappingOutput1" ) );
    assertSame( sparkEngineContext.getMapping( "mappingOutput1" ), mappingForOutput1 );
    assertNull( sparkEngineContext.getMapping( "mappingOutput2" ) );
  }

  @Test
  public void testInputRdd() {
    assertFalse( sparkEngineContext.getInitialRdd().isPresent() );

    sparkEngineContext.setInitialRdd( javaRDD );
    assertEquals( javaRDD.collect(), sparkEngineContext.getInitialRdd().get().collect() );

    sparkEngineContext.setInitialRdd( javaRDD2 );
    assertEquals( javaRDD2.collect(), sparkEngineContext.getInitialRdd().get().collect() );

    sparkEngineContext.addInitialRdd( "stepName", javaRDD );
    assertEquals( javaRDD.collect(), sparkEngineContext.getInitialRdd( "stepName" ).get().collect() );
    assertEquals( javaRDD2.collect(), sparkEngineContext.getInitialRdd().get().collect() );
  }

  @Test
  public void testAddInputRdd() {
    sparkEngineContext.addInitialRdd( "stepName", javaRDD );
    assertEquals( javaRDD.collect(), sparkEngineContext.getInitialRdd().get().collect() );
    assertEquals( javaRDD.collect(), sparkEngineContext.getInitialRdd( "stepName" ).get().collect() );

    sparkEngineContext.setInitialRdd( javaRDD2 );
    assertEquals( javaRDD2.collect(), sparkEngineContext.getInitialRdd().get().collect() );
    assertEquals( javaRDD.collect(), sparkEngineContext.getInitialRdd( "stepName" ).get().collect() );
  }

  @Test
  public void testFinalRdd() {
    assertFalse( sparkEngineContext.getFinalRdd().isPresent() );

    sparkEngineContext.setFinalRdd( javaRDD );
    assertEquals( javaRDD.collect(), sparkEngineContext.getFinalRdd().get().collect() );

    sparkEngineContext.setFinalRdd( javaRDD2 );
    assertEquals( javaRDD2.collect(), sparkEngineContext.getFinalRdd().get().collect() );

    sparkEngineContext.addFinalRdd( "stepName", javaRDD );
    assertEquals( javaRDD.collect(), sparkEngineContext.getFinalRdd( "stepName" ).get().collect() );
    assertEquals( javaRDD2.collect(), sparkEngineContext.getFinalRdd().get().collect() );

    assertTrue( sparkEngineContext.getFinalRdds().containsKey( "stepName" ) );
  }

  @Test
  public void testAddFinalRdd() {
    sparkEngineContext.addFinalRdd( "stepName", javaRDD );
    assertEquals( javaRDD.collect(), sparkEngineContext.getFinalRdd().get().collect() );
    assertEquals( javaRDD.collect(), sparkEngineContext.getFinalRdd( "stepName" ).get().collect() );

    sparkEngineContext.setFinalRdd( javaRDD2 );
    assertEquals( javaRDD2.collect(), sparkEngineContext.getFinalRdd().get().collect() );
    assertEquals( javaRDD.collect(), sparkEngineContext.getFinalRdd( "stepName" ).get().collect() );
    assertTrue( sparkEngineContext.getFinalRdds().containsKey( "stepName" ) );
  }

  @Test
  public void testInputDataset() {
    assertFalse( sparkEngineContext.getInitialDataset().isPresent() );

    sparkEngineContext.setInitialDataset( dataset );
    assertEquals( dataset.collectAsList(), sparkEngineContext.getInitialDataset().get().collectAsList() );

    sparkEngineContext.setInitialDataset( dataset2 );
    assertEquals( dataset2.collectAsList(), sparkEngineContext.getInitialDataset().get().collectAsList() );

    sparkEngineContext.addInitialDataset( "stepName", dataset );
    assertEquals( dataset.collectAsList(), sparkEngineContext.getInitialDataset( "stepName" ).get().collectAsList() );
    assertEquals( dataset2.collectAsList(), sparkEngineContext.getInitialDataset().get().collectAsList() );
  }

  @Test
  public void testAddInputDataset() {
    sparkEngineContext.addInitialDataset( "stepName", dataset );
    assertEquals( dataset.collectAsList(), sparkEngineContext.getInitialDataset().get().collectAsList() );
    assertEquals( dataset.collectAsList(), sparkEngineContext.getInitialDataset( "stepName" ).get().collectAsList() );

    sparkEngineContext.setInitialDataset( dataset2 );
    assertEquals( dataset2.collectAsList(), sparkEngineContext.getInitialDataset().get().collectAsList() );
    assertEquals( dataset.collectAsList(), sparkEngineContext.getInitialDataset( "stepName" ).get().collectAsList() );
  }

  @Test
  public void testFinalDataset() {
    assertFalse( sparkEngineContext.getFinalDataset().isPresent() );

    sparkEngineContext.setFinalDataset( dataset );
    assertEquals( dataset.collectAsList(), sparkEngineContext.getFinalDataset().get().collectAsList() );

    sparkEngineContext.setFinalDataset( dataset2 );
    assertEquals( dataset2.collectAsList(), sparkEngineContext.getFinalDataset().get().collectAsList() );

    sparkEngineContext.addFinalDataset( "stepName", dataset );
    assertEquals( dataset.collectAsList(), sparkEngineContext.getFinalDataset( "stepName" ).get().collectAsList() );
    assertEquals( dataset2.collectAsList(), sparkEngineContext.getFinalDataset().get().collectAsList() );

    assertTrue( sparkEngineContext.getFinalDatasets().containsKey( "stepName" ) );
  }
}
