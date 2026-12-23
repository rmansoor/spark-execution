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

package com.pentaho.di.engine.spark.impl.ops.groupby;

import com.pentaho.di.engine.spark.annotations.DatasetTunable;
import com.pentaho.di.engine.spark.impl.ops.groupby.mapper.MemoryGroupByMetaDataMapper;
import com.pentaho.di.engine.spark.impl.ops.groupby.model.GroupByAelMeta;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.apache.spark.api.java.JavaSparkContext;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.memgroupby.MemoryGroupByMeta;
import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;

/**
 * Native Spark Operation for the PDI Memory Group By Step
 * <p>
 * Created by Joe Rice - 2/22/2018
 */
@DatasetTunable
@SparkOperationMapping( stepIds = { "MemoryGroupBy" } )
public class MemoryGroupBySparkOperation extends BaseGroupBySparkOperation {
  private static final long serialVersionUID = 1778585150509557393L;
  private static final Class<?> PKG = MemoryGroupBySparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( MemoryGroupBySparkOperation.class );

  // Message keys
  private static final String INITIALIZING_OPERATION = "MemoryGroupBySparkOperation.InitializingOperation";
  private static final String MEMORY_GROUPBY_META_LOADED = "MemoryGroupBySparkOperation.MemoryGroupByMetaLoaded";
  private static final String MEMORY_GROUPBY_SPECIFIC_CONFIGURATION = "MemoryGroupBySparkOperation.MemoryGroupBySpecificConfiguration";
  private static final String GROUP_FIELDS_COUNT = "MemoryGroupBySparkOperation.GroupFieldsCount";
  private static final String AGGREGATE_FIELDS_COUNT = "MemoryGroupBySparkOperation.AggregateFieldsCount";
  private static final String ALWAYS_RETURN_RESULT_ROW = "MemoryGroupBySparkOperation.AlwaysReturnResultRow";
  private static final String INITIALIZATION_COMPLETED = "MemoryGroupBySparkOperation.InitializationCompleted";
  private static final String MAPPING_MEMORY_GROUPBY_META_TO_AEL = "MemoryGroupBySparkOperation.MappingMemoryGroupByMetaToAel";
  private static final String INPUT_ROW_META_FIELDS = "MemoryGroupBySparkOperation.InputRowMetaFields";
  private static final String OUTPUT_ROW_META_FIELDS = "MemoryGroupBySparkOperation.OutputRowMetaFields";
  private static final String SUCCESSFULLY_MAPPED = "MemoryGroupBySparkOperation.SuccessfullyMapped";

  private final transient MemoryGroupByMeta memoryGroupByMeta;

  @SuppressWarnings( "unused" )
  private MemoryGroupBySparkOperation( Operation operation,
                                       Transformation transformation,
                                       StepMeta stepMeta,
                                       JavaSparkContext sparkContext,
                                       ExecutionContext executionContext ) {
    super( operation, transformation, stepMeta, sparkContext, executionContext );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    memoryGroupByMeta = MetaHelper.getTypedStepMeta( stepMeta, MemoryGroupByMeta.class );
    LOG.logRowlevel( BaseMessages.getString( PKG, MEMORY_GROUPBY_META_LOADED ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, MEMORY_GROUPBY_SPECIFIC_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, GROUP_FIELDS_COUNT, memoryGroupByMeta.getGroupField() != null ? memoryGroupByMeta.getGroupField().length : 0 ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, AGGREGATE_FIELDS_COUNT, memoryGroupByMeta.getAggregateField() != null ? memoryGroupByMeta.getAggregateField().length : 0 ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, ALWAYS_RETURN_RESULT_ROW, memoryGroupByMeta.isAlwaysGivingBackOneRow() ) );

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( MemoryGroupBySparkOperation::new );
  }

  @Override
  protected GroupByAelMeta mapToGroupByAelMeta( RowMetaInterface inRowMeta,
                                                RowMetaInterface outRowMeta ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, MAPPING_MEMORY_GROUPBY_META_TO_AEL ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_ROW_META_FIELDS, inRowMeta != null ? inRowMeta.size() : 0 ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OUTPUT_ROW_META_FIELDS, outRowMeta != null ? outRowMeta.size() : 0 ) );

    // Build the GroupBy Ael model from the incoming metadata
    GroupByAelMeta aelMeta = MemoryGroupByMetaDataMapper
      .fromPdiToAelGroupByMeta( memoryGroupByMeta, inRowMeta, outRowMeta );

    LOG.logRowlevel( BaseMessages.getString( PKG, SUCCESSFULLY_MAPPED ) );
    return aelMeta;
  }
}
