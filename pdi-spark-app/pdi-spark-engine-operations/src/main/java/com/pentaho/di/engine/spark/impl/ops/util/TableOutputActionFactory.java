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

import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.steps.tableoutput.TableOutputMeta;

public class TableOutputActionFactory {
  private static final String HIVE2_TYPE = "HIVE2";
  private static final String HIVE_WAREHOUSE_CONNECTOR = "HIVEWAREHOUSE";
  private static final String IMPALA_SIMBA_TYPE = "IMPALASIMBA";

  private TableOutputActionFactory() {
    // Private constructor hides instantiation of utility classes
  }

  public static TableOutputAction createTableOutputAction( TransMeta transMeta, TableOutputMeta outputMeta ) {
    String databaseType = outputMeta.getDatabaseMeta().getDatabaseInterface().getPluginId();
    switch ( databaseType ) {
      case HIVE2_TYPE:
        return new HiveTableOutputActionImpl();
      case HIVE_WAREHOUSE_CONNECTOR:
        return new TableOutputWarehouseActionImpl();
      case IMPALA_SIMBA_TYPE:
        return new ImpalaTableOutputActionImpl( outputMeta, transMeta );
      default:
        return new TableOutputActionImpl( transMeta, outputMeta );
    }
  }

}
