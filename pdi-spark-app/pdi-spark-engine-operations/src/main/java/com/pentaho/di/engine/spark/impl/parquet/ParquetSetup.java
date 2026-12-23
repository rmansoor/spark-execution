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

import static org.pentaho.big.data.kettle.plugins.formats.parquet.output.ParquetOutputMetaBase.ParquetVersion;
import static org.pentaho.big.data.kettle.plugins.formats.parquet.output.ParquetOutputMetaBase.ParquetVersion.PARQUET_2;

/**
 * Created by Vasilina_Terehova on 9/25/2017.
 */
public class ParquetSetup {

  public static final String ENABLE_DICTIONARY = "parquet.enable.dictionary";
  public static final String BLOCK_SIZE = "parquet.block.size";
  public static final String PAGE_SIZE = "parquet.page.size";
  public static final String DICTIONARY_PAGE_SIZE = "parquet.dictionary.page.size";
  public static final String WRITER_VERSION = "parquet.writer.version";

  public enum WriterVersion {
    PARQUET_1_0( "v1" ),
    PARQUET_2_0( "v2" );

    private final String code;

    WriterVersion( String code ) {
      this.code = code;
    }

    public String getCode() {
      return code;
    }

  }

  public static void enableDictionary( Configuration configuration, boolean useDictionary ) {
    configuration.setBoolean( ENABLE_DICTIONARY, useDictionary );
  }

  public static void setBlockSize( Configuration configuration, int uiBlockSize ) {
    if ( uiBlockSize > 0 ) {
      configuration.setInt( BLOCK_SIZE, uiBlockSize * 1024 * 1024 );
    }
  }

  public static void setPageSize( Configuration configuration, int uiPageSize ) {
    if ( uiPageSize > 0 ) {
      configuration.setInt( PAGE_SIZE, uiPageSize * 1024 );
    }
  }

  public static void getDictionaryPageSize( Configuration configuration, int uiDictSize ) {
    if ( uiDictSize > 0 ) {
      configuration.setInt( DICTIONARY_PAGE_SIZE, uiDictSize * 1024 );
    }
  }

  public static void setParquetVersion( Configuration configuration, ParquetVersion uiParquetVersionName ) {
    WriterVersion writerVersion = null;
    if ( uiParquetVersionName == null ) {
      uiParquetVersionName = PARQUET_2;
    }
    switch ( uiParquetVersionName ) {
      case PARQUET_1:
        writerVersion = WriterVersion.PARQUET_1_0;
        break;
      case PARQUET_2:
        writerVersion = WriterVersion.PARQUET_2_0;
        break;
      default:
        writerVersion = WriterVersion.PARQUET_2_0;
        break;
    }
    configuration.set( WRITER_VERSION, writerVersion.toString() );
  }

}
