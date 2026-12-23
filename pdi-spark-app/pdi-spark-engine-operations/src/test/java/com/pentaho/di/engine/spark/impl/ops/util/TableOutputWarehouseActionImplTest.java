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

import org.apache.spark.sql.SaveMode;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.junit.MockitoJUnitRunner;

import static org.junit.Assert.assertEquals;

@RunWith( MockitoJUnitRunner.class )
public class TableOutputWarehouseActionImplTest {

  private TableOutputWarehouseActionImpl tableWarehouseActionUnderTest;

  @Before
  public void setup() {
    tableWarehouseActionUnderTest = new TableOutputWarehouseActionImpl();
  }

  @Test
  public void testTruncateTable() throws Exception {
    assertEquals( SaveMode.Append, tableWarehouseActionUnderTest.getSaveMode() );
    tableWarehouseActionUnderTest.truncateTable( "tableNameNotUsed" );

    assertEquals( SaveMode.Overwrite, tableWarehouseActionUnderTest.getSaveMode() );
  }

  @Test
  public void testColumnName() {
    String columnName = tableWarehouseActionUnderTest.constructColumnName( "Not Included", "Included" );

    assertEquals( "Included", columnName );
  }
}
