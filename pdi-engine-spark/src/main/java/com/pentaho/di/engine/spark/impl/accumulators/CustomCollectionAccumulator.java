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

package com.pentaho.di.engine.spark.impl.accumulators;

import org.apache.spark.util.AccumulatorV2;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Custom Spark Accumulator for the collection.
 * Synchronized read and write access and the method copyReset return a copy of the collections and resets the actual.
 * This way we can get and send the collection items in thread-safe way.
 * Note that the copyReset method is different form the copyAndReset method that returns a zero value collection
 *
 * @param <T> the type of elements in the Custom Collection Accumulator
 */
public class CustomCollectionAccumulator<T> extends AccumulatorV2<T, List<T>> {
  private List<T> eventList = Collections.synchronizedList( new ArrayList<T>() );
  private ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

  /**
   * Returns true if the collection has zero elements. False otherwise
   *
   * @return true if the size of the list is zero; false otherwise
   */
  @Override public boolean isZero() {
    //read lock
    lock.readLock().lock();
    try {
      return eventList.size() == 0;
    } finally {
      lock.readLock().unlock();
    }
  }

  /**
   * Creates a new copy of the collection.
   *
   * @return copy of the collection
   */
  @Override public CustomCollectionAccumulator<T> copy() {
    CustomCollectionAccumulator<T> eventListToRet = null;
    //read lock
    lock.readLock().lock();
    try {
      eventListToRet = _copy();
    } finally {
      lock.readLock().unlock();
    }
    return eventListToRet;
  }

  private CustomCollectionAccumulator<T> _copy() {
    CustomCollectionAccumulator<T> eventListToRet = new CustomCollectionAccumulator<>();
    eventListToRet.eventList.addAll( eventList );
    return eventListToRet;
  }

  /**
   * Reset the collection accumulator. The collection will be empty after the call.
   */
  @Override public void reset() {
    //write lock
    lock.writeLock().lock();
    try {
      eventList.clear();
    } finally {
      lock.writeLock().unlock();
    }
  }

  /**
   * Accumulates by appending the specified element to the end of this list.
   *
   * @param v element to be appended to this list and accumulated
   */
  @Override public void add( T v ) {
    //write lock
    lock.writeLock().lock();
    try {
      eventList.add( v );
    } finally {
      lock.writeLock().unlock();
    }
  }

  /**
   * Merges another same-type accumulator into this one and update its state
   *
   * @param other CustomCollectionAccumulator with the elements to be added to this CustomCollectionAccumulator
   */
  @Override public void merge( AccumulatorV2<T, List<T>> other ) {
    if ( other instanceof CustomCollectionAccumulator ) {
      //write lock
      lock.writeLock().lock();
      try {
        eventList.addAll( other.value() );
      } finally {
        lock.writeLock().unlock();
      }
    }
  }

  /**
   * Returns the list of elements present in the accumulator
   *
   * @return list of elements present in the accumulator
   */
  @Override public List<T> value() {
    //read lock
    lock.readLock().lock();
    try {
      return Collections.unmodifiableList( new ArrayList<T>( eventList ) );
    } finally {
      lock.readLock().unlock();
    }
  }

  /**
   * Returns the copy the actual list of elements present in the accumulator and reset the accumulator.
   *
   * @return new CustomCollectionAccumulator filled with the elements present in the accumulator previous to the reset
   */
  public CustomCollectionAccumulator<T> copyReset() {
    CustomCollectionAccumulator<T> eventListToRet = null;
    //write lock
    lock.writeLock().lock();
    try {
      eventListToRet = _copy();
      eventList.clear();
    } finally {
      lock.writeLock().unlock();
    }
    return eventListToRet;
  }
}
