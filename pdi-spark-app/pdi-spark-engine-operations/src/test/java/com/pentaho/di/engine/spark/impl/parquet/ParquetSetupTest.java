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

package com.pentaho.di.engine.spark.impl.parquet;

import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.hadoop.ParquetOutputFormat;
import org.junit.Test;
import org.pentaho.big.data.kettle.plugins.formats.parquet.output.ParquetOutputMetaBase;

import static org.junit.Assert.assertEquals;

/**
 * Created by Vasilina_Terehova on 9/25/2017.
 */
public class ParquetSetupTest {

  @Test
  public void testConfigurationEnableDictionaryTrue() {
    Configuration configuration = new Configuration();
    ParquetSetup.enableDictionary( configuration, true );
    assertEquals( "true", configuration.get( ParquetOutputFormat.ENABLE_DICTIONARY ) );
  }

  @Test
  public void testConfigurationEnableDictionaryFalse() {
    Configuration configuration = new Configuration();
    ParquetSetup.enableDictionary( configuration, false );
    assertEquals( "false", configuration.get( ParquetOutputFormat.ENABLE_DICTIONARY ) );
  }

  @Test
  public void testConfigurationSetPageSize() {
    Configuration configuration = new Configuration();
    ParquetSetup.setPageSize( configuration, 64 );
    assertEquals( 64 * 1024, configuration.getInt( ParquetOutputFormat.PAGE_SIZE, 0 ) );
    assertEquals( 0, configuration.getInt( ParquetOutputFormat.BLOCK_SIZE, 0 ) );
    assertEquals( 0, configuration.getInt( ParquetOutputFormat.DICTIONARY_PAGE_SIZE, 0 ) );
  }

  @Test
  public void testConfigurationSetPageSizeMinusValue() {
    Configuration configuration = new Configuration();
    ParquetSetup.setPageSize( configuration, -5 );
    assertEquals( null, configuration.get( ParquetOutputFormat.PAGE_SIZE ) );
  }

  @Test
  public void testConfigurationSetBlockSize() {
    Configuration configuration = new Configuration();
    ParquetSetup.setBlockSize( configuration, 64 );
    assertEquals( 64 * 1024 * 1024, configuration.getInt( ParquetOutputFormat.BLOCK_SIZE, 0 ) );
    assertEquals( 0, configuration.getInt( ParquetOutputFormat.PAGE_SIZE, 0 ) );
    assertEquals( 0, configuration.getInt( ParquetOutputFormat.DICTIONARY_PAGE_SIZE, 0 ) );
  }

  @Test
  public void testConfigurationSetBlockSizeMinusValue() {
    Configuration configuration = new Configuration();
    ParquetSetup.setBlockSize( configuration, -5 );
    assertEquals( null, configuration.get( ParquetOutputFormat.BLOCK_SIZE ) );
  }

  @Test
  public void testConfigurationSetDictSize() {
    Configuration configuration = new Configuration();
    ParquetSetup.getDictionaryPageSize( configuration, 64 );
    assertEquals( 64 * 1024, configuration.getInt( ParquetOutputFormat.DICTIONARY_PAGE_SIZE, 0 ) );
    assertEquals( 0, configuration.getInt( ParquetOutputFormat.PAGE_SIZE, 0 ) );
    assertEquals( 0, configuration.getInt( ParquetOutputFormat.BLOCK_SIZE, 0 ) );
  }

  @Test
  public void testConfigurationSetDictSizeMinusValue() {
    Configuration configuration = new Configuration();
    ParquetSetup.getDictionaryPageSize( configuration, -5 );
    assertEquals( null, configuration.get( ParquetOutputFormat.DICTIONARY_PAGE_SIZE ) );
  }

  @Test
  public void testConfigurationParquetVersion1() {
    Configuration configuration = new Configuration();
    ParquetSetup.setParquetVersion( configuration, ParquetOutputMetaBase.ParquetVersion.PARQUET_1 );
    assertEquals( ParquetProperties.WriterVersion.PARQUET_1_0.name(),
      configuration.get( ParquetOutputFormat.WRITER_VERSION ) );
  }

  @Test
  public void testConfigurationParquetVersion2() {
    Configuration configuration = new Configuration();
    ParquetSetup.setParquetVersion( configuration, ParquetOutputMetaBase.ParquetVersion.PARQUET_2 );
    assertEquals( ParquetProperties.WriterVersion.PARQUET_2_0.name(),
      configuration.get( ParquetOutputFormat.WRITER_VERSION ) );
  }

  @Test
  public void testConfigurationParquetVersion2ByDefault() {
    Configuration configuration = new Configuration();
    ParquetSetup.setParquetVersion( configuration, null );
    assertEquals( ParquetProperties.WriterVersion.PARQUET_2_0.name(),
      configuration.get( ParquetOutputFormat.WRITER_VERSION ) );
  }

}
