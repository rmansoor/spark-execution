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

import com.google.common.collect.ImmutableList;
import com.pentaho.di.engine.spark.SystemManager;
import com.pentaho.di.engine.spark.api.SparkOperationFactoryPluginRegistry;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.test.PdiSparkEngineOpsTestUtil;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.FunctionConfigUtil;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.hamcrest.BaseMatcher;
import org.hamcrest.Description;
import org.hamcrest.Matcher;
import org.hamcrest.TypeSafeMatcher;
import org.junit.After;
import org.junit.Before;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.mockito.junit.MockitoJUnitRunner;
import org.mockito.stubbing.Answer;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.exception.KettleMissingPluginsException;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.core.exception.KettleXMLException;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaBoolean;
import org.pentaho.di.core.row.value.ValueMetaInteger;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.trans.TransMeta;

import java.io.IOException;
import java.net.URL;
import java.sql.Timestamp;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.validateMockitoUsage;

/*
 * NOTE: some tests don't use all the mocks,
 * MockitoJUnitRunner.Silent avoids org.mockito.exceptions.misusing.UnnecessaryStubbingException
 */
@RunWith( MockitoJUnitRunner.Silent.class )
public abstract class BaseSparkTest {
  private static final String HADOOP_FILE_INPUT_PLUGIN = "HadoopFileInputPlugin";
  private static final String TEXT_FILE_INPUT_PLUGIN = "TextFileInput";
  private static final String HADOOP_FILE_OUTPUT_PLUGIN = "HadoopFileOutputPlugin";
  private static final String TEXT_FILE_OUTPUT_PLUGIN = "TextFileOutput";
  protected JavaSparkContext javaSparkContext;
  protected SparkSession sparkSession;

  @Mock protected Subscriber subscriber;
  @Mock protected ExecutionContext executionContext;
  @Mock protected SystemManager systemManager;
  @Mock protected SparkOperationFactoryPluginRegistry pluginRegistry;


  @After public final void tearDownContext() throws Exception {
    if ( javaSparkContext != null ) {
      javaSparkContext.stop();
    }
    validateMockitoUsage();
  }

  @Before public void before() throws Exception {
    KettleEnvironment.init();
    Util.overridePlugin( HADOOP_FILE_INPUT_PLUGIN, TEXT_FILE_INPUT_PLUGIN );
    Util.overridePlugin( HADOOP_FILE_OUTPUT_PLUGIN, TEXT_FILE_OUTPUT_PLUGIN );

    MockitoAnnotations.initMocks( this );
    sparkSession = PdiSparkEngineOpsTestUtil.configureWithDefaults( SparkSession.builder() )
        .appName( this.getClass().getSimpleName() )
      .getOrCreate();
    javaSparkContext = new JavaSparkContext( sparkSession.sparkContext() );
    FunctionConfigUtil.systemManager = systemManager;
    lenient().when( systemManager.getOperationFactoryPluginRegistry() ).thenReturn( pluginRegistry );
    lenient().doReturn( new MetricsAccumulator( javaSparkContext, "operationID" ) ).when( subscriber ).getMetricsAccumulator();
  }

  @After
  public void after() throws IOException {
    PdiSparkEngineOpsTestUtil.close( sparkSession, javaSparkContext );
    sparkSession = null;
    javaSparkContext = null;
  }

  public TransMeta getTransMeta( String ktrName ) throws KettleXMLException, KettleMissingPluginsException {
    String file = Optional.ofNullable( getClass().getClassLoader().getResource( ktrName ) )
      .map( URL::getFile )
      .orElseThrow( IllegalArgumentException::new );
    return new TransMeta( file );
  }

  public Answer runRunnable() {
    return invocation -> {
      ( (Runnable) invocation.getArguments()[ 0 ] ).run();
      return null;
    };
  }

  protected Matcher<Dataset<Row>> matchDataset( Object... expecteds ) {
    return new BaseMatcher<Dataset<Row>>() {
      @Override public void describeTo( Description description ) {
      }

      @Override public boolean matches( Object o ) {
        assertDataset( (Dataset) o, expecteds );
        return true;
      }
    };
  }

  protected Matcher<Dataset> matchDatasetCount( int expectedResultCount ) {
    return new BaseMatcher<Dataset>() {
      @Override public void describeTo( Description description ) {
      }

      @Override public boolean matches( Object o ) {
        assertDatasetCount( (Dataset) o, expectedResultCount );
        return true;
      }
    };
  }

  private void assertRddCount( JavaRDD<Row> o, int expectedResultCount ) {
    List<Row> list = o.collect();

    assertEquals( expectedResultCount, list.size() );
  }

  private void assertDatasetCount( Dataset<Row> o, int expectedResultCount ) {
    List<Row> list = o.collectAsList();

    assertEquals( expectedResultCount, list.size() );
  }

  protected Matcher<CompletableFuture<JavaRDD<Row>>> matchFutureRdd( Object... expecteds ) {
    return new TypeSafeMatcher<CompletableFuture<JavaRDD<Row>>>() {
      @Override public void describeTo( Description description ) {
      }

      @Override protected boolean matchesSafely( CompletableFuture<JavaRDD<Row>> item ) {
        assertRdd( item.join(), expecteds );
        return true;
      }
    };
  }

  protected Matcher<CompletableFuture<Dataset<Row>>> matchFutureDataset( Object... expecteds ) {
    return new TypeSafeMatcher<CompletableFuture<Dataset<Row>>>() {
      @Override public void describeTo( Description description ) {
      }

      @Override protected boolean matchesSafely( CompletableFuture<Dataset<Row>> item ) {
        assertDataset( item.join(), expecteds );
        return true;
      }
    };
  }

  private void assertRdd( JavaRDD<Row> o, Object[] expecteds ) {
    List<Row> list = o.collect();
    for ( int i = 0; i < expecteds.length; i++ ) {
      assertEquals( expecteds[ i ], list.get( i ) );
    }
  }

  private void assertDataset( Dataset<Row> o, Object[] expecteds ) {
    List<Row> list = o.collectAsList();
    for ( int i = 0; i < expecteds.length; i++ ) {
      assertEquals( expecteds[ i ], list.get( i ) );
    }
  }

  public List<Row> getTestRows() {
    RowMetaInterface rowMeta = getTestRowMeta();

    List<Row> rows = ImmutableList.<Row>builder()
      .add( new KettleRow( rowMeta, new Object[] { "foo", 123L, true } ) )
      .add( new KettleRow( rowMeta, new Object[] { "bar", 321L, false } ) )
      .build();
    return rows;
  }

  public RowMetaInterface getTestRowMeta() {
    RowMetaInterface rowMeta = new RowMeta();
    rowMeta.addValueMeta( new ValueMetaString( "stringField" ) );
    rowMeta.addValueMeta( new ValueMetaInteger( "intField" ) );
    rowMeta.addValueMeta( new ValueMetaBoolean( "booleanField" ) );
    return rowMeta;
  }

  // Simply converts a string to java.sql.Date (which is used by Spark)
  protected Timestamp date( String date ) {
    try {
      SimpleDateFormat format = new SimpleDateFormat( "MM-dd-yy" );
      return new Timestamp( format.parse( date ).getTime() );
    } catch ( ParseException e ) {
      throw new RuntimeException( "Unable to parse date." );
    }
  }

  // Simply converts a string to java.sql.Timestamp (which is used by Spark)
  protected Timestamp time( String date ) {
    try {
      SimpleDateFormat format = new SimpleDateFormat( "MM-dd-yyyy HH:mm:ss" );
      return new Timestamp( format.parse( date ).getTime() );
    } catch ( ParseException e ) {
      throw new RuntimeException( "Unable to parse date." );
    }
  }

  protected <E> E createOperation( TransMeta transMeta, String id, SparkOperationFactory factory ) {
    try {
      Transformation transformation = TransMetaConverter.convert( transMeta );
      Operation operation = new Operation( id, (org.pentaho.di.engine.model.Transformation) transformation );
      return (E) factory.getOperation( operation, transformation, transMeta.findStep( id ), javaSparkContext, executionContext );
    } catch ( KettlePluginException e ) {
      throw new RuntimeException( "Unexepcted error trying to create spark operation.", e );
    }
  }
}
