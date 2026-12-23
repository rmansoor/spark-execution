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

import com.pentaho.di.engine.spark.spi.KettleRow;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.pentaho.big.data.kettle.plugins.hbase.input.HBaseInputMeta;
import org.pentaho.big.data.kettle.plugins.hbase.meta.AELHBaseMappingImpl;
import org.pentaho.big.data.kettle.plugins.hbase.meta.AELHBaseValueMetaImpl;
import org.pentaho.big.data.kettle.plugins.hbase.output.HBaseOutputMeta;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.hadoop.shim.api.hbase.mapping.Mapping;
import org.pentaho.hadoop.shim.api.hbase.meta.HBaseValueMetaInterface;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class StubUtil {

  public static final int STUB_SIZE = 5;

  public static List<Cell> stubListOfCells() {
    List<Cell> cells = new ArrayList<>( STUB_SIZE );

    for ( int i = 0; i < STUB_SIZE; i++ ) {
      Cell cell = new KeyValue( Bytes.toBytes( 1 ), Bytes.toBytes( "family" ), Bytes.toBytes( "Col-" + i ),
        Bytes.toBytes( "val-" + i ) );
      cells.add( cell );
    }

    return cells;
  }

  public static List<HBaseValueMetaInterface> stubOutputFields( int startIndex ) {
    List<HBaseValueMetaInterface> outputFields = new ArrayList<>( STUB_SIZE );

    for ( int i = startIndex; i < STUB_SIZE; i++ ) {
      AELHBaseValueMetaImpl vm =
        new AELHBaseValueMetaImpl( i == 0, "Col-" + i, "Col-" + i, "family", "mappingName", "tableName" );
      vm.setHBaseTypeFromString( "String" );
      outputFields.add( vm );
    }

    return outputFields;
  }

  public static List<ValueMetaInterface> stubInputFields() {
    List<ValueMetaInterface> inputFields = new ArrayList<>( STUB_SIZE );

    AELHBaseValueMetaImpl vm = new AELHBaseValueMetaImpl( true, "Rowkey", null, null, "mappingName", "tableName" );
    vm.setHBaseTypeFromString( "Integer" );
    inputFields.add( vm );

    for ( int i = 1; i <= STUB_SIZE; i++ ) {
      vm = new AELHBaseValueMetaImpl( false, "Col-" + i, "Col-" + i, "family", "mappingName", "tableName" );
      vm.setHBaseTypeFromString( "String" );
      inputFields.add( vm );
    }

    return inputFields;
  }

  public static KettleRow stubKettleRow() {
    List<StructField> fields = new ArrayList<StructField>() {{
      add( DataTypes.createStructField( "Rowkey", DataTypes.StringType, true ) );
      add( DataTypes.createStructField( "Col-0", DataTypes.StringType, true ) );
      add( DataTypes.createStructField( "Col-1", DataTypes.StringType, true ) );
      add( DataTypes.createStructField( "Col-2", DataTypes.StringType, true ) );
      add( DataTypes.createStructField( "Col-3", DataTypes.StringType, true ) );
      add( DataTypes.createStructField( "Col-4", DataTypes.StringType, true ) );
    }};

    Object[] values = new Object[] { new Long( "1" ), "val-0", "val-1", "val-2", "val-3", "val-4" };

    return new KettleRow( DataTypes.createStructType( fields ), values );
  }

  public static Mapping stubTypedMapping() {
    AELHBaseMappingImpl mapping = new AELHBaseMappingImpl();
    mapping.setKeyName( "Rowkey" );
    mapping.setKeyType( Mapping.KeyType.INTEGER );
    mapping.setTableName( "Table" );
    mapping.setMappingName( "Mapping" );
    Map<String, HBaseValueMetaInterface> stubMap = stubOutputFields( 1 )
      .stream()
      .collect( Collectors.toMap( HBaseValueMetaInterface::getAlias, vm -> vm ) );
    mapping.setMappedColumns( stubMap );
    return mapping;
  }

  public static HBaseInputMeta stubInputStepMeta() {
    HBaseInputMeta stub = new HBaseInputMeta( null, null, null, null, null );
    stub.setMapping( stubTypedMapping() );

    return stub;
  }

  public static HBaseOutputMeta stubOutputStepMeta() {
    HBaseOutputMeta stub = new HBaseOutputMeta( null, null, null, null );
    stub.setMapping( stubTypedMapping() );

    return stub;
  }

  public static RowMetaInterface stubRowMeta() {
    RowMetaInterface fields = new RowMeta();
    for ( int i = 0; i < STUB_SIZE; i++ ) {
      fields.addValueMeta( new ValueMetaString( "col" + i ) );
    }
    return fields;
  }
}
