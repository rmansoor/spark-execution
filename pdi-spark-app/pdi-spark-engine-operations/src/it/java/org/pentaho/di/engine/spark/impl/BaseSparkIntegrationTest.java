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

import org.apache.spark.sql.SparkSession;
import org.junit.After;
import org.junit.Before;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.exception.KettleMissingPluginsException;
import org.pentaho.di.core.exception.KettleXMLException;
import org.pentaho.di.core.logging.KettleLogStore;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.plugins.PluginRegistry;
import org.pentaho.di.core.plugins.PluginTypeInterface;
import org.pentaho.di.core.plugins.StepPluginType;
import com.pentaho.di.engine.spark.api.SparkOperationResolver;
import com.pentaho.di.engine.spark.impl.SparkEngine;
import com.pentaho.di.engine.spark.impl.ops.AbortSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.AvroInputSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.AvroOutputSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.FileInputSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.FileOutputSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.FilterSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.JavaFilterSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.JoinRowsSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.KafkaSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.KinesisSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.MergeJoinSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.MergeRowsSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.MetaInjectSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.OrcInputSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.OrcOutputSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.ParquetInputSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.ParquetOutputSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.RecordsFromStreamSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.RowsFromResultSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.RowsToResultSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.SortSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.StreamLookupSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.SwitchCaseSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.TableInputSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.TableOutputSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.TransExecutorSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.WriteToLogOperation;
import com.pentaho.di.engine.spark.impl.ops.groupby.GroupBySparkOperation;
import com.pentaho.di.engine.spark.impl.ops.groupby.MemoryGroupBySparkOperation;
import com.pentaho.di.engine.spark.impl.ops.mapping.MappingInputSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.mapping.MappingOutputSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.mapping.MappingSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.mapping.SimpleMappingSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.uniquerows.UniqueRowsByHashSetSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.uniquerows.UniqueRowsSparkOperation;
import com.pentaho.di.engine.spark.impl.resolvers.PluginRegistryResolver;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.core.annotations.Step;

import java.io.Serializable;
import java.net.URL;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;

public abstract class BaseSparkIntegrationTest {

  protected SparkEngine sparkEngine;

  @Before
  public void before() throws Exception {
    SparkSession.builder().master( "local[*]" ).getOrCreate();
    injectSparkOperationsIntoPluginRegistry();

    ExecutorService executorService = Executors.newCachedThreadPool();

    PluginRegistry pluginRegistry = PluginRegistry.getInstance();
    Function<Object, LogChannelInterface> logChannel = KettleLogStore.getLogChannelInterfaceFactory()::create;
    SparkOperationResolver operationResolver = new PluginRegistryResolver( "", pluginRegistry, logChannel );
    sparkEngine = new SparkEngine( executorService, operationResolver );
  }

  @After
  public void after() {
    SparkSession.builder().getOrCreate().stop();
  }

  protected TransMeta getTransMeta( String ktrName ) throws KettleXMLException, KettleMissingPluginsException {
    String file = Optional.ofNullable( getClass().getClassLoader().getResource( ktrName ) )
      .map( URL::getFile )
      .orElseThrow( IllegalArgumentException::new );
    return new TransMeta( file );
  }

  // TODO Maybe we can parse the Beans XML to inject operations into the Plugin registry
  protected void injectSparkOperationsIntoPluginRegistry() throws Exception {
    KettleEnvironment.init();
    PluginRegistry pluginRegistry = PluginRegistry.getInstance();

    Map<String, Callable> pluginMap = new HashMap<>();
    pluginMap.put( "TextFileInput", FileInputSparkOperation::factory );
    pluginMap.put( "HadoopFileInputPlugin", FileInputSparkOperation::factory );
    pluginMap.put( "TextFileOutput", FileOutputSparkOperation::factory );
    pluginMap.put( "HadoopFileOutputPlugin", FileOutputSparkOperation::factory );

    pluginMap.put( "ParquetInput", ParquetInputSparkOperation::factory );
    pluginMap.put( "ParquetOutput", ParquetOutputSparkOperation::factory );
    pluginMap.put( "AvroOutput", AvroOutputSparkOperation::factory );
    pluginMap.put( "AvroInputNew", AvroInputSparkOperation::factory );
    pluginMap.put( "OrcOutput", OrcOutputSparkOperation::factory );
    pluginMap.put( "OrcInput", OrcInputSparkOperation::factory );

    pluginMap.put( "SortRows", SortSparkOperation::factory );
    pluginMap.put( "FilterRows", FilterSparkOperation::factory );
    pluginMap.put( "StreamLookup", StreamLookupSparkOperation::factory );
    pluginMap.put( "GroupBy", GroupBySparkOperation::factory );
    pluginMap.put( "MemoryGroupBy", MemoryGroupBySparkOperation::factory );
    pluginMap.put( "Unique", UniqueRowsSparkOperation::factory );
    pluginMap.put( "UniqueRowsByHashSet", UniqueRowsByHashSetSparkOperation::factory );
    pluginMap.put( "MergeJoin", MergeJoinSparkOperation::factory );
    pluginMap.put( "RecordsFromStream", RecordsFromStreamSparkOperation::factory );
    pluginMap.put( "KafkaConsumerInput", KafkaSparkOperation::factory );
    pluginMap.put( "KinesisConsumer", KinesisSparkOperation::factory );
    pluginMap.put( "MQTTConsumer", MQTTSparkOperation::factory );
    pluginMap.put( "Abort", AbortSparkOperation::factory );
    pluginMap.put( "TransExecutor", TransExecutorSparkOperation::factory );
    pluginMap.put( "RowsFromResult", RowsFromResultSparkOperation::factory );
    pluginMap.put( "RowsToResult", RowsToResultSparkOperation::factory );
    pluginMap.put( "WriteToLog", WriteToLogOperation::factory );
    pluginMap.put( "MetaInject", MetaInjectSparkOperation::factory );
    pluginMap.put( "SimpleMapping", SimpleMappingSparkOperation::factory );
    pluginMap.put( "MappingInput", MappingInputSparkOperation::factory );
    pluginMap.put( "MappingOutput", MappingOutputSparkOperation::factory );
    pluginMap.put( "Mapping", MappingSparkOperation::factory );
    pluginMap.put( "TableOutput", TableOutputSparkOperation::factory );
    pluginMap.put( "TableInput", TableInputSparkOperation::factory );
    pluginMap.put( "SwitchCase", SwitchCaseSparkOperation::factory );
    pluginMap.put( "MergeRows", MergeRowsSparkOperation::factory );
    pluginMap.put( "JoinRows", JoinRowsSparkOperation::factory );
    pluginMap.put( "JavaFilter", JavaFilterSparkOperation::factory );

    Class<? extends PluginTypeInterface> pluginType = StepPluginType.class;
    Class tClass = SparkOperationFactory.class;
    for ( String id : pluginMap.keySet() ) {
      pluginRegistry.addClassFactory( pluginType, tClass, id, pluginMap.get( id ) );
    }
  }

}
