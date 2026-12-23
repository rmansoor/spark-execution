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

package com.pentaho.di.engine.spark.impl.subscribers;

import com.google.common.collect.ImmutableMap;
import com.pentaho.di.engine.spark.annotations.DatasetTunable;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.execution.DriverTask;
import com.pentaho.di.engine.spark.impl.execution.OperationDependency;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.engine.spark.util.OperationSubjects;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.commons.collections.CollectionUtils;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.storage.StorageLevel;
import org.apache.spark.util.AccumulatorV2;

import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * OperationSubscriber that can apply {@link DatasetTunable}
 * options to Datasets as they are passed into a SparkOperation
 */
public class TunableOperationSubscriber extends OperationSubscriber {
  private static final String BEING_PERSISTED_BY = "Dataset is persisted by : %s";
  private static final String BEING_CACHED = "Dataset is being cached";
  private Boolean requestCache;
  private Boolean requestCoalesce;
  private Integer numPartitions;
  private String partitionColumns;
  private StorageLevel persistLevel;
  private FunctionLogger logger;

  public TunableOperationSubscriber( Map<SparkOperation, Dataset<Row>> inputs,
                                     ImmutableMap<SparkOperation, OperationDependency> targets,
                                     Set<DriverTask> activeTasks,
                                     SparkOperation sparkOperation,
                                     Map<String, AccumulatorV2> accumulators,
                                     OperationSubjects subjects,
                                     MetricsAccumulator metricsAccumulator ) {
    super( inputs, targets, activeTasks, sparkOperation, accumulators, subjects, metricsAccumulator );

    BaseSparkOperation base = (BaseSparkOperation) sparkOperation;
    this.requestCache = base.getCacheBefore();
    this.requestCoalesce = base.getCoalesceBefore();
    this.numPartitions = base.getNumPartitions();
    this.partitionColumns = base.getRepartitionColumns();
    this.persistLevel = base.getPersistTypeBefore();
    logger = Util.getOperationLogger( this );
  }

  @Override
  public Optional<Dataset<Row>> getDatasetInput() {
    return super.getDatasetInputs().values().stream().reduce( Dataset::union ).map( this::prepareDataset );
  }

  @Override
  public Map<SparkOperation, Dataset<Row>> getDatasetInputs() {
    return super.getDatasetInputs().entrySet().stream().collect(
      Collectors.toMap( Map.Entry::getKey, e -> this.prepareDataset( e.getValue() ) )
    );
  }

  /**
   * Tuning is applied by checking for numPartitions first,
   * then attempts to apply a coalesce if the partitioning is decreasing
   * Partitioning Options: Repartition (number.repartition.before, repartition.columns) xor Coalesce (coalesce) or None
   * Persistence Options: Service Level (persist.storageLevel) xor Cache (cache)
   * <p>
   * Partitioning Options are applied then persistence options are applied.
   * <p>
   * Persistence and caching options are applied in each scenario separately
   * as the modified dataset needs to be returned in order for the method call
   * to take affect
   *
   * @param input dataset to tune
   * @return tuned dataset
   */
  @Override
  public Dataset<Row> prepareDataset( Dataset<Row> input ) {
    Dataset<Row> result = input;
    // Repartition or Coalese
    if ( Optional.ofNullable( numPartitions ).isPresent() ) {
      if ( Optional.ofNullable( requestCoalesce ).isPresent() && requestCoalesce ) {
        // Coalesce
        logger.basic( String.format( "dataset is coalesced to %d", numPartitions ) );
        result = result.coalesce( numPartitions );
      } else if ( Optional.ofNullable( partitionColumns ).isPresent() ) {
        // Repartition By Column
        logger.basic( String.format( "dataset is repartitioned to %d on these columns: %s",
          numPartitions, partitionColumns ) );

        String[] repartitionColumns = partitionColumns.split( "," );

        //Only use column names that are valid based on the incoming dataset
        Column[] columns = Arrays.stream( filterInvalidColumnNames( repartitionColumns, result.columns() ) )
          .map( String::trim )
          .map( Column::new )
          .toArray( size -> new Column[ size ] );

        result = result.repartition( numPartitions, columns );
      } else {
        logger.basic( String.format( "dataset is repartitioned to %d", numPartitions ) );
        result = result.repartition( numPartitions );
      }
    }

    // After doing coalesce or partition or nothing apply persistence
    if ( Optional.ofNullable( persistLevel ).isPresent() ) {
      logger.basic( String.format( BEING_PERSISTED_BY, persistLevel.description() ) );
      result = result.persist( persistLevel );
    } else if ( Optional.ofNullable( requestCache ).isPresent() && requestCache ) {
      logger.basic( BEING_CACHED );
      result = result.cache();
    }
    return result;
  }

  /**
   * Identifies invalid column names and logs them back to the user,
   * then returns a list of column names that are valid
   *
   * @param repartitionColumns
   * @param datasetColumns
   * @return
   */
  private String[] filterInvalidColumnNames( String[] repartitionColumns, String[] datasetColumns ) {
    List<String> repartitionList = Arrays.asList( repartitionColumns );
    List<String> datasetList = Arrays.asList( datasetColumns );
    Collection<String> invalidColumns = CollectionUtils.subtract(
      repartitionList, datasetList );

    invalidColumns.stream().forEach(
      s -> logger.basic( String.format( "Could not partition on Column:%s. It does not exist", s ) ) );

    return (String[]) CollectionUtils.intersection( repartitionList, datasetList )
      .stream().toArray( size -> new String[ size ] );
  }
}
