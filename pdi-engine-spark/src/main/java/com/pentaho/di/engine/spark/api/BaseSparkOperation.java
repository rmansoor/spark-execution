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

package com.pentaho.di.engine.spark.api;

import com.pentaho.di.engine.spark.annotations.SparkTuningSetting;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.storage.StorageLevel;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.step.StepMetaInterface;

import java.util.UUID;

/**
 * Base class for the Native Spark Operations.
 * <p>
 * Implements the getId method retuning the name of the kettle step and the getUUID that returns a unique identifier
 * Supports Spark tuning settings which are injected into specific SparkOperation
 */
public abstract class BaseSparkOperation implements SparkOperation {
  private static final long serialVersionUID = 4421916893382560199L;
  protected final Operation operation;
  protected final String operationUUID;

  @SparkTuningSetting( key = "cache", type = Boolean.class )
  protected Boolean cacheBefore;

  @SparkTuningSetting( key = "coalesce", type = Boolean.class )
  protected Boolean coalesceBefore;

  @SparkTuningSetting( key = "repartition.columns", type = String.class )
  protected String repartitionColumns;

  @SparkTuningSetting( key = "repartition.numPartitions", type = Integer.class )
  protected Integer numPartitions;

  @SparkTuningSetting( key = "persist.storageLevel", type = StorageLevel.class )
  protected StorageLevel persistTypeBefore;

  @SuppressWarnings( "unused" )
  protected BaseSparkOperation( Operation operation ) {
    this.operation = operation;
    this.operationUUID = generateOperationUUID( operation );
  }

  private static String generateOperationUUID( Operation operation ) {
    return operation.getId() + "_" + UUID.randomUUID();
  }

  /**
   * Gets the step name of this operation
   *
   * @return the step name
   */
  @Override
  public String getId() {
    return operation.getId();
  }

  /**
   * Gets the spark operation unique identifier
   *
   * @return unique identifier for this spark operation
   */
  @Override
  public String getUUID() {
    return this.operationUUID;
  }

  protected SparkSession spark() {
    return SparkSession.builder().getOrCreate();
  }

  protected Dataset<Row> emptyDataset() {
    return spark().emptyDataFrame();
  }

  protected <E extends StepMetaInterface> StructType structTypeFromStepMeta( StepMeta stepMeta, Class clazz ) {
    E mappingOutputMeta = (E) MetaHelper.getTypedStepMeta( stepMeta, clazz );
    RowMetaInterface rowMeta = MetaHelper.getRowMeta( mappingOutputMeta.getParentStepMeta() );
    return new StructTypeMapper( rowMeta ).schema();
  }

  public Boolean getCacheBefore() {
    return cacheBefore;
  }

  public void setCacheBefore( boolean flag ) {
    cacheBefore = flag;
  }

  public Boolean getCoalesceBefore() {
    return coalesceBefore;
  }

  public void setCoalesceBefore( boolean flag ) {
    coalesceBefore = flag;
  }

  public String getRepartitionColumns() {
    return repartitionColumns;
  }

  public void setRepartitionColumns( String repartitionColumns ) {
    this.repartitionColumns = repartitionColumns;
  }

  public Integer getNumPartitions() {
    return numPartitions;
  }

  public void setNumPartitions( Integer numPartitions ) {
    this.numPartitions = numPartitions;
  }

  public StorageLevel getPersistTypeBefore() {
    return persistTypeBefore;
  }

  public void setPersistTypeBefore( StorageLevel storageLevel ) {
    persistTypeBefore = storageLevel;
  }
}
