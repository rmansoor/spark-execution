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
import com.pentaho.di.engine.spark.impl.ops.groupby.mapper.GroupByMetaDataMapper;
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
import org.pentaho.di.trans.steps.groupby.GroupByMeta;
import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;

/**
 * Native Spark Operation for the PDI Group By Step
 * <p>
 * Created by Joe Rice - 2/6/2018
 */
@DatasetTunable
@SparkOperationMapping( stepIds = { "GroupBy" } )
public class GroupBySparkOperation extends BaseGroupBySparkOperation {
  private static final long serialVersionUID = 1778585150509557393L;
  private static final Class<?> PKG = GroupBySparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( GroupBySparkOperation.class );

  // Message keys
  private static final String INITIALIZING_OPERATION = "GroupBySparkOperation.InitializingOperation";
  private static final String GROUPBY_META_LOADED = "GroupBySparkOperation.GroupByMetaLoaded";
  private static final String GROUPBY_SPECIFIC_CONFIGURATION = "GroupBySparkOperation.GroupBySpecificConfiguration";
  private static final String GROUP_FIELDS_COUNT = "GroupBySparkOperation.GroupFieldsCount";
  private static final String AGGREGATE_FIELDS_COUNT = "GroupBySparkOperation.AggregateFieldsCount";
  private static final String PASS_ALL_ROWS = "GroupBySparkOperation.PassAllRows";
  private static final String ALWAYS_RETURN_RESULT_ROW = "GroupBySparkOperation.AlwaysReturnResultRow";
  private static final String INITIALIZATION_COMPLETED = "GroupBySparkOperation.InitializationCompleted";
  private static final String MAPPING_GROUPBY_META_TO_AEL = "GroupBySparkOperation.MappingGroupByMetaToAel";
  private static final String INPUT_ROW_META_FIELDS = "GroupBySparkOperation.InputRowMetaFields";
  private static final String OUTPUT_ROW_META_FIELDS = "GroupBySparkOperation.OutputRowMetaFields";
  private static final String SUCCESSFULLY_MAPPED = "GroupBySparkOperation.SuccessfullyMapped";

  private final transient GroupByMeta groupByMeta;

  @SuppressWarnings( "unused" )
  private GroupBySparkOperation( Operation operation,
                                 Transformation transformation,
                                 StepMeta stepMeta,
                                 JavaSparkContext sparkContext,
                                 ExecutionContext executionContext ) {
    super( operation, transformation, stepMeta, sparkContext, executionContext );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    groupByMeta = MetaHelper.getTypedStepMeta( stepMeta, GroupByMeta.class );
    LOG.logRowlevel( BaseMessages.getString( PKG, GROUPBY_META_LOADED ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, GROUPBY_SPECIFIC_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, GROUP_FIELDS_COUNT, groupByMeta.getGroupField() != null ? groupByMeta.getGroupField().length : 0 ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, AGGREGATE_FIELDS_COUNT, groupByMeta.getAggregateField() != null ? groupByMeta.getAggregateField().length : 0 ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, PASS_ALL_ROWS, groupByMeta.passAllRows() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, ALWAYS_RETURN_RESULT_ROW, groupByMeta.isAlwaysGivingBackOneRow() ) );

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( GroupBySparkOperation::new );
  }

  @Override
  protected GroupByAelMeta mapToGroupByAelMeta( RowMetaInterface inRowMeta,
                                                RowMetaInterface outRowMeta ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, MAPPING_GROUPBY_META_TO_AEL ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, INPUT_ROW_META_FIELDS, inRowMeta != null ? inRowMeta.size() : 0 ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, OUTPUT_ROW_META_FIELDS, outRowMeta != null ? outRowMeta.size() : 0 ) );

    // Build the GroupBy Ael model from the incoming metadata
    GroupByAelMeta aelMeta = GroupByMetaDataMapper
      .fromPdiToAelGroupByMeta( groupByMeta, inRowMeta, outRowMeta );

    LOG.logRowlevel( BaseMessages.getString( PKG, SUCCESSFULLY_MAPPED ) );
    return aelMeta;
  }
}
