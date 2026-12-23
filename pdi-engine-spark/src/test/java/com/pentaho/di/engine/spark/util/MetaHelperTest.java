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

package com.pentaho.di.engine.spark.util;

import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import org.junit.Before;
import org.junit.Test;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.steps.datagrid.DataGridMeta;
import org.pentaho.di.trans.steps.fileinput.text.TextFileInputMeta;

import java.util.HashMap;
import java.util.Map;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThat;

public class MetaHelperTest {

  @Before
  public void before() throws Exception {
    KettleEnvironment.init();
  }

  @Test
  public void testGetFromMeta() {
    TextFileInputMeta meta = new TextFileInputMeta();
    meta.setErrorCountField( "field123" );
    meta.setErrorFieldsField( null );
    assertThat(
      MetaHelper.getFromMeta( meta, "errorCountField" ),
      equalTo( "field123" ) );
    assertThat(
      MetaHelper.getFromMeta( meta, "errorFieldsField" ),
      equalTo( null ) );

    DataGridMeta gridMeta = new DataGridMeta();
    gridMeta.setFieldName( new String[] { "foo", "bar " } );
    gridMeta.setEmptyString( new boolean[] { true, true } );

    assertThat(
      MetaHelper.getFromMeta( gridMeta, "fieldName" ),
      equalTo( new String[] { "foo", "bar " } ) );
    assertThat(
      MetaHelper.getFromMeta( gridMeta, "setEmptyString" ),
      equalTo( new boolean[] { true, true } ) );

  }

  @Test
  public void getGetTransMetaNullEnv() throws Exception {
    TransMeta meta = new TransMeta( getClass().getClassLoader().getResource( "fileInFilter.ktr" ).getFile() );
    Transformation transformation = TransMetaConverter.convert( meta );
    TransMeta transMeta = MetaHelper.getTransMeta( transformation, null );
    assertNotNull( transMeta );
  }

  @Test
  public void getGetTransMetaWithEnv() throws Exception {
    TransMeta meta = new TransMeta( getClass().getClassLoader().getResource( "fileInFilter.ktr" ).getFile() );
    Map<String, Object> environments = new HashMap<>();
    environments.put( "param1", "valueParam1" );
    environments.put( "param2", "valueParam2" );
    environments.put( "param3", "" );

    Transformation transformation = TransMetaConverter.convert( meta );
    TransMeta transMeta = MetaHelper.getTransMeta( transformation, null );
    assertEquals( "${param1}", transMeta.environmentSubstitute( "${param1}" ) );
    assertEquals( "${param2}", transMeta.environmentSubstitute( "${param2}" ) );
    assertEquals( "${param3}", transMeta.environmentSubstitute( "${param3}" ) );

    transMeta = MetaHelper.getTransMeta( transformation, environments );
    assertEquals( "valueParam1", transMeta.environmentSubstitute( "${param1}" ) );
    assertEquals( "valueParam2", transMeta.environmentSubstitute( "${param2}" ) );
    assertEquals( "", transMeta.environmentSubstitute( "${param3}" ) );
  }

}
