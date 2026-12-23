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

package com.pentaho.di.engine.spark.impl.ops;

import com.google.common.reflect.ClassPath;
import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.util.SparkStepsCategory;
import org.junit.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * {@link SparkStepsCategory#SPARK_AWARE_STEPS} is what the readiness views and the Spoon canvas use to tell a user
 * that a step has a Spark native operation. It lives in a module that cannot see the operations, so nothing else
 * keeps it in step with the {@link SparkOperationMapping} annotations. This test does.
 */
public class SparkAwareStepsConsistencyTest {
  private static final String OPERATIONS_PACKAGE = "com.pentaho.di.engine.spark.impl.ops";

  @Test
  public void sparkAwareStepsAreExactlyTheStepIdsOfTheNativeOperations() throws IOException, ClassNotFoundException {
    Set<String> mappedStepIds = new TreeSet<>();
    ClassLoader loader = getClass().getClassLoader();
    for ( ClassPath.ClassInfo info : ClassPath.from( loader ).getTopLevelClassesRecursive( OPERATIONS_PACKAGE ) ) {
      // do not initialize the class: only the annotation is needed
      SparkOperationMapping mapping =
        Class.forName( info.getName(), false, loader ).getAnnotation( SparkOperationMapping.class );
      if ( mapping != null ) {
        mappedStepIds.addAll( Arrays.asList( mapping.stepIds() ) );
      }
    }
    assertFalse( "no @SparkOperationMapping found in " + OPERATIONS_PACKAGE, mappedStepIds.isEmpty() );

    Set<String> sparkAware = new TreeSet<>( SparkStepsCategory.SPARK_AWARE_STEPS );

    Set<String> listedWithoutOperation = new TreeSet<>( sparkAware );
    listedWithoutOperation.removeAll( mappedStepIds );
    assertTrue( "SPARK_AWARE_STEPS lists steps that have no native operation: " + listedWithoutOperation,
      listedWithoutOperation.isEmpty() );

    Set<String> operationNotListed = new TreeSet<>( mappedStepIds );
    operationNotListed.removeAll( sparkAware );
    assertTrue( "native operations missing from SPARK_AWARE_STEPS: " + operationNotListed,
      operationNotListed.isEmpty() );
  }
}
