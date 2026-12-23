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
import com.pentaho.di.engine.spark.util.Util;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import java.util.Map;

public class SparkTuner {
  public static final String SPARK_PROPERTIES_LABEL = "sparkTuningParameters";
  private static final String OUTPUT_REPARTITION_NUMBER = "num.output.partitions";
  private static final String OUTPUT_COALESCE = "output.coalesce";
  private static final String COALESCE_MESSAGE_TEMPLATE = "dataset is coalesced to %s";
  private static final String REPARTITION_MESSAGE_TEMPLATE = "dataset is repartitioned to %s";

  private SparkTuner() {
    throw new IllegalStateException( "Utility Class" );
  }

  public static Dataset<Row> applyRepartitioning( Subscriber subscriber, StepMeta stepMeta, Dataset<Row> dataset ) {
    if ( hasProperties( stepMeta ) ) {
      TransMeta transMeta = stepMeta.getParentTransMeta();
      Map<String, String> sparkProperties = stepMeta.getAttributes( SPARK_PROPERTIES_LABEL );

      if ( sparkProperties.get( OUTPUT_REPARTITION_NUMBER ) != null ) {
        int numPartitions = Integer.parseInt(
          transMeta.environmentSubstitute( sparkProperties.get( OUTPUT_REPARTITION_NUMBER ) ) );

        if ( sparkProperties.get( OUTPUT_COALESCE ) != null
          && Boolean.parseBoolean( transMeta.environmentSubstitute( sparkProperties.get( OUTPUT_COALESCE ) ) ) ) {

          Util.getOperationLogger( subscriber ).basic(
            String.format( COALESCE_MESSAGE_TEMPLATE, numPartitions ) );
          return dataset.coalesce( numPartitions );
        } else {

          Util.getOperationLogger( subscriber ).basic( String.format(
            REPARTITION_MESSAGE_TEMPLATE, numPartitions ) );
          return dataset.repartition( numPartitions );
        }
      }
    }

    return dataset;
  }

  private static boolean hasProperties( StepMeta stepMeta ) {
    Map<String, String> sparkProperties = stepMeta.getAttributes( SPARK_PROPERTIES_LABEL );

    return ( sparkProperties != null && sparkProperties.size() > 0 );
  }
}
