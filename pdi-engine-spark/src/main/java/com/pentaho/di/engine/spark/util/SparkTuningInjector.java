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

import com.pentaho.di.engine.spark.annotations.DataFrameWriterTunable;
import com.pentaho.di.engine.spark.annotations.DatasetTunable;
import com.pentaho.di.engine.spark.annotations.JdbcTunable;
import com.pentaho.di.engine.spark.annotations.JoinTunable;
import com.pentaho.di.engine.spark.annotations.SparkTuningSetting;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.api.SparkOperation;
import org.apache.spark.storage.StorageLevel;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Utility class to pull step level Spark Tuning Parameters and inject them into the {@link
 * BaseSparkOperation} of the SparkOperation
 */
public class SparkTuningInjector {

  // Name strings are from https://github.com/apache/spark/blob/v2.3.2/core/src/main/scala/org/apache/spark/storage/StorageLevel.scala#L172
  // The way out injector works is the strings are converted to lower case so take SCALA values and lower case them.
  // See https://spark.apache.org/docs/2.3.2/rdd-programming-guide.html#which-storage-level-to-choose for which value
  // to choose.
  // Note if the value of the strings are changed it will break backwards compatablity.
  public static final String NONE = "none";  // No operation
  public static final String DISK_ONLY = "disk_only";  // Store RDD partions only on disk.
  public static final String DISK_ONLY_2 = "disk_only_2";
  // Store RDD partoins only on disk and replicate each partion on two cluster nodes.
  public static final String MEMORY_ONLY = "memory_only"; // Store RDD as Java serialized object off the JVM heap.
  public static final String MEMORY_ONLY_2 = "memory_only_2";
  // Store RDD as Java serialized object and replicate each partion on two cluster nodes.
  public static final String MEMORY_ONLY_SER = "memory_only_ser";
  // Store RDD as serialized Java object (one byte array per partion)
  public static final String MEMORY_ONLY_SER_2 = "memory_only_ser_2";
  //Store RDD as serialized Java object (one byte array per partion) and replicate on two cluster nodes
  public static final String MEMORY_AND_DISK = "memory_and_disk";
  // Store RDD as Java serialized object of the JVM heap if it doesn't fit save to disk.
  public static final String MEMORY_AND_DISK_2 = "memory_and_disk_2";
  // Same memory and disk and replicate on two cluster nodes
  public static final String MEMORY_AND_DISK_SER = "memory_and_disk_ser";
  // Same as memory_only_ser but spill partitions that doesn't fit in memory to disk
  public static final String MEMORY_AND_DISK_SER_2 = "memory_and_disk_ser_2";
  // Same as memory_only_ser2 but spill partitions that don't fit in memory to disk
  public static final String OFF_HEAP = "off_heap";
  private static final Class<?> PKG = SparkTuningInjector.class;
  private static final String MSG_TUNING_PARAMETERS = "SparkTuningInjector.sparkTuningParameters";
  // Utilize off-heap memory: https://apacheignite.readme.io/v1.0/docs/off-heap-memory
  private SparkOperation sparkOperation;
  private StepMeta stepMeta;
  private WebsocketLogger log;

  public SparkTuningInjector( SparkOperation sparkOperation, StepMeta stepMeta ) {
    this.sparkOperation = sparkOperation;
    this.stepMeta = stepMeta;
    this.log = new WebsocketLogger();
  }

  private static StorageLevel mapToSparkStorageLevel( String identifier, String s ) {
    if ( s == null ) {
      return null;
    }

    String cleanStr = s.trim().replaceAll( "\\s", "" ).toLowerCase();

    switch ( cleanStr ) {
      case NONE:
        return StorageLevel.NONE();
      case DISK_ONLY:
        return StorageLevel.DISK_ONLY();
      case DISK_ONLY_2:
        return StorageLevel.DISK_ONLY_2();
      case MEMORY_ONLY:
        return StorageLevel.MEMORY_ONLY();
      case MEMORY_ONLY_2:
        return StorageLevel.MEMORY_ONLY_2();
      case MEMORY_ONLY_SER:
        return StorageLevel.MEMORY_ONLY_SER();
      case MEMORY_ONLY_SER_2:
        return StorageLevel.MEMORY_ONLY_SER_2();
      case MEMORY_AND_DISK:
        return StorageLevel.MEMORY_AND_DISK();
      case MEMORY_AND_DISK_2:
        return StorageLevel.MEMORY_AND_DISK_2();
      case MEMORY_AND_DISK_SER:
        return StorageLevel.MEMORY_AND_DISK_SER();
      case MEMORY_AND_DISK_SER_2:
        return StorageLevel.MEMORY_AND_DISK_SER_2();
      case OFF_HEAP:
        return StorageLevel.OFF_HEAP();
      default:
        String msg =
          "Tuning parameter for " + identifier + " is not a valid value ("
            + "" + NONE + '\"' + ","
            + "" + DISK_ONLY + '\"' + ","
            + "" + DISK_ONLY_2 + '\"' + ","
            + "" + MEMORY_ONLY + '\"' + ","
            + "" + MEMORY_ONLY_2 + '\"' + ","
            + "" + MEMORY_ONLY_SER + '\"' + ","
            + "" + MEMORY_ONLY_SER_2 + '\"' + ","
            + "" + MEMORY_AND_DISK + '\"' + ","
            + "" + MEMORY_AND_DISK_2 + '\"' + ","
            + "" + MEMORY_AND_DISK_SER + '\"' + ","
            + "" + MEMORY_AND_DISK_SER_2 + '\"' + ","
            + "" + OFF_HEAP + '\"' + ","
            + ")";
        throw new IllegalArgumentException( msg );
    }
  }

  private static List<Field> collectFields( Class<?> cls ) {
    List<Field> out = new ArrayList<>();
    while ( cls != null ) {
      Field[] fields = cls.getDeclaredFields();
      for ( Field f : fields ) {
        out.add( f );
      }

      cls = cls.getSuperclass();
    }

    return out;
  }

  /**
   * Utility method that uses reflection match parameter keys from the stepMeta and sets the corresponding fields in the
   * {@link BaseSparkOperation}
   *
   * @return
   * @throws RuntimeException
   */
  public SparkOperation injectTuningSettings() {
    String msg = BaseMessages.getString( PKG, MSG_TUNING_PARAMETERS, sparkOperation.getId() );
    log.basic( msg );
    Map<String, String> tuningParams = stepMeta.getAttributes( "sparkTuningParameters" );
    if ( ( sparkOperation.getClass().isAnnotationPresent( DatasetTunable.class )
      || ( sparkOperation.getClass().isAnnotationPresent( DataFrameWriterTunable.class ) )
      || ( sparkOperation.getClass().isAnnotationPresent( JdbcTunable.class ) )
      || ( sparkOperation.getClass().isAnnotationPresent( JoinTunable.class ) ) )
      && tuningParams != null && tuningParams.size() > 0 ) {
      collectFields( sparkOperation.getClass() ).stream()
        .filter( f -> f.isAnnotationPresent( SparkTuningSetting.class ) )
        .forEach( f -> {
          String key = f.getAnnotation( SparkTuningSetting.class ).key();
          String val = stepMeta.getParentTransMeta().environmentSubstitute( tuningParams.get( key ) );
          setValueOnField( f, key, val );
        } );
    }
    return sparkOperation;
  }

  private void setValueOnField( Field field, String key, String val ) {
    if ( val != null ) {
      try {
        field.setAccessible( true );
        Object objectValue = mapToObjectType( val, field.getAnnotation( SparkTuningSetting.class ) );
        field.set( sparkOperation, objectValue );
        log.basic( "* " + key + "=" + objectValue );
      } catch ( IllegalArgumentException e ) {
        log.error( e.getMessage() );
      } catch ( IllegalAccessException ex ) {
        throw new SparkEngineException( ex.getMessage() );
      }
    }
  }

  /**
   * Tries to map the String value to the proper type determined by the SparkTuningSetting, if not an
   * IllegalArgumentException is thrown
   *
   * @param val
   * @param setting
   * @return converted type
   */
  private Object mapToObjectType( String val, SparkTuningSetting setting ) {

    String identifier = sparkOperation.getId() + " - " + setting.key();
    String msgPrefix = "Tuning parameter for " + identifier;
    Class clazz = setting.type();
    if ( val == null || val.isEmpty() ) {
      String msg = msgPrefix + " is not set or is empty and will not be used.";
      throw new IllegalArgumentException( msg );
    }

    if ( clazz.equals( Boolean.class ) ) {

      if ( val.equalsIgnoreCase( Boolean.TRUE.toString() ) || val.equalsIgnoreCase( Boolean.FALSE.toString() ) ) {
        return Boolean.parseBoolean( val );
      } else {
        String msg = msgPrefix + " is not a boolean value.";
        throw new IllegalArgumentException( msg );
      }
    } else if ( clazz.equals( Integer.class ) ) {
      try {
        return Integer.parseInt( val );
      } catch ( Exception e ) {
        String msg = msgPrefix + " is not an integer value.";
        throw new IllegalArgumentException( msg );
      }
    } else if ( clazz.equals( StorageLevel.class ) ) {
      return mapToSparkStorageLevel( identifier, val );
    } else {
      return val;
    }
  }
}
