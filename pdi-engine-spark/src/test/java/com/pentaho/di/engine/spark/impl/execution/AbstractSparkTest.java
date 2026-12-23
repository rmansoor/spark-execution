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

package com.pentaho.di.engine.spark.impl.execution;

import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.test.PdiSparkEngineTestUtil;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.After;
import org.junit.Before;
import org.mockito.Mockito;

import java.util.stream.Collector;
import java.util.stream.Collectors;

public class AbstractSparkTest {

  protected SparkSession sparkSession;
  protected JavaSparkContext javaSparkContext;
  protected JavaSparkContext spiedJavaSparkContext;

  @Before
  public final void setUpContext() throws Exception {
    sparkSession = PdiSparkEngineTestUtil.configureWithDefaults( SparkSession.builder() )
      .appName( this.getClass().getSimpleName() )
      .getOrCreate();

    javaSparkContext = new JavaSparkContext( sparkSession.sparkContext() );
    spiedJavaSparkContext = Mockito.spy( javaSparkContext );

  }

  @After
  public final void tearDownContext() throws Exception {
    PdiSparkEngineTestUtil.close( sparkSession, javaSparkContext );
    sparkSession = null;
    javaSparkContext = null;
  }

  protected void forwardInputs( Subscriber subscriber ) {
    JavaRDD<Row> input = subscriber.getInput().orElseGet( javaSparkContext::emptyRDD );
    subscriber.setOutput( input );
  }

  protected <T> Collector<T, ?, JavaRDD<T>> parallelize() {
    return Collectors.collectingAndThen( Collectors.<T>toList(), javaSparkContext::parallelize );
  }
}
