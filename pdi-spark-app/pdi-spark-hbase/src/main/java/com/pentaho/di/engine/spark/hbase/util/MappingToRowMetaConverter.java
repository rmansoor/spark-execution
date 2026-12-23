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

package com.pentaho.di.engine.spark.hbase.util;

import org.pentaho.big.data.kettle.plugins.hbase.meta.AELHBaseValueMetaImpl;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.hadoop.shim.api.hbase.mapping.Mapping;

public class MappingToRowMetaConverter {

  private MappingToRowMetaConverter() {
  }

  public static RowMetaInterface getRowMetaFromMappings( Mapping mapping ) {
    RowMeta rowMeta = new RowMeta();

    if ( mapping.getMappedColumns() != null ) {
      /**
       * Convert mapping meta data into a ValueMeta
       * in order to encode value as a column value
       */
      AELHBaseValueMetaImpl rowKey =
        new AELHBaseValueMetaImpl( true, mapping.getKeyName(), null, null, mapping.getMappingName(),
          mapping.getTableName() );
      rowKey.setHBaseTypeFromString( mapping.getKeyType().toString() );

      rowMeta.addValueMeta( rowKey );

      mapping.getMappedColumns().values().stream().forEach( vm -> rowMeta.addValueMeta( vm ) );

      return rowMeta;
    }

    //If null return empty
    return new RowMeta();
  }
}
