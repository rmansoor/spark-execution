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

package com.crosswalkdata.di.trans.steps.lakehouse;

import org.pentaho.di.core.CheckResultInterface;
import org.pentaho.di.core.Const;
import org.pentaho.di.core.annotations.Step;
import org.pentaho.di.trans.step.StepMeta;

import java.util.Arrays;
import java.util.List;

/**
 * Delta Table Output: writes the incoming rows to a Delta table by name or by path. Modes: append, overwrite, and
 * overwrite of the rows that match a condition (Delta's replaceWhere). Optional schema evolution (mergeSchema) and
 * partition columns. The output rows are the input rows.
 */
@Step(
  id = DeltaTableOutputMeta.STEP_ID,
  name = "DeltaTableOutput.Name",
  description = "DeltaTableOutput.Description",
  image = "com/crosswalkdata/di/trans/steps/lakehouse/delta-output.svg",
  categoryDescription = "Lakehouse",
  i18nPackageName = "com.crosswalkdata.di.trans.steps.lakehouse" )
public class DeltaTableOutputMeta extends LakehouseStepMeta {

  public static final String STEP_ID = "DeltaTableOutput";
  public static final String TABLE = "table";
  public static final String PATH = "path";
  public static final String MODE = "mode";
  public static final String CONDITION = "condition";
  public static final String MERGE_SCHEMA = "merge_schema";
  public static final String PARTITION_COLUMNS = "partition_columns";
  public static final String MODE_APPEND = "append";
  public static final String MODE_OVERWRITE = "overwrite";
  public static final String MODE_REPLACE_WHERE = "replace_where";
  public static final List<String> MODES = Arrays.asList( MODE_APPEND, MODE_OVERWRITE, MODE_REPLACE_WHERE );
  private static final String[] TAGS = { TABLE, PATH, MODE, CONDITION, MERGE_SCHEMA, PARTITION_COLUMNS };

  @Override
  protected String[] settingTags() {
    return TAGS;
  }

  @Override
  protected String defaultValue( String tag ) {
    return MODE.equals( tag ) ? MODE_APPEND : null;
  }

  @Override
  protected void checkSettings( List<CheckResultInterface> remarks, StepMeta stepMeta ) {
    if ( Const.isEmpty( get( TABLE ) ) == Const.isEmpty( get( PATH ) ) ) {
      error( remarks, stepMeta, "DeltaTableOutput.Check.TableOrPath" );
    }
    String mode = Const.NVL( get( MODE ), MODE_APPEND );
    if ( !MODES.contains( mode ) ) {
      error( remarks, stepMeta, "DeltaTableOutput.Check.Mode" );
    }
    if ( MODE_REPLACE_WHERE.equals( mode ) && Const.isEmpty( get( CONDITION ) ) ) {
      error( remarks, stepMeta, "DeltaTableOutput.Check.Condition" );
    }
  }
}
