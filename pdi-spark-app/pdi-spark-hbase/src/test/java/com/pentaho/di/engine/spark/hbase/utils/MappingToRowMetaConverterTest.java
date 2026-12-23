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

package com.pentaho.di.engine.spark.hbase.utils;

import com.pentaho.di.engine.spark.hbase.util.MappingToRowMetaConverter;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.big.data.kettle.plugins.hbase.meta.AELHBaseMappingImpl;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.row.RowMetaInterface;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

@RunWith( MockitoJUnitRunner.class )
public class MappingToRowMetaConverterTest {
  private RowMetaInterface rowMeta;

  @Before
  public void setup() throws Exception {
    KettleEnvironment.init();
  }

  @Test
  public void rowMetaConversionTest() {
    rowMeta = MappingToRowMetaConverter.getRowMetaFromMappings(
      StubUtil.stubInputStepMeta().getMapping()
    );

    assertNotNull( rowMeta );
    assertEquals( StubUtil.stubInputStepMeta().getMapping().getMappedColumns().size() + 1,
      rowMeta.getValueMetaList().size() );
  }

  @Test
  public void returnEmptyRowMeta() {
    rowMeta = MappingToRowMetaConverter.getRowMetaFromMappings( new AELHBaseMappingImpl() );
    assertEquals( 0, rowMeta.getValueMetaList().size() );
  }
}
