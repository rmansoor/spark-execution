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

package com.pentaho.di.engine.spark.impl;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.Row;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.engine.model.Transformation;

import java.util.HashMap;

public abstract class BaseStreamingOperationTest {
  @Mock protected JavaRDD<Row> kettleRdd;

  protected Transformation transformation;
  protected Transformation subtransformation;
  protected String transformationPath = "subtranslocation.ktr";

  public void setup() {
    try {
      KettleEnvironment.init();
    } catch ( KettleException e ) {
      throw new RuntimeException( "Unable to init KettleEnvironment in BaseStreamingSparkOperationTest.", e );
    }
    MockitoAnnotations.initMocks( this );

    transformation = new Transformation( "transformationId" );
    HashMap<String, Transformation> transformationConfig = new HashMap<>();
    subtransformation = new Transformation( "subtransformation" );
    transformationConfig.put( transformationPath, subtransformation );
    transformation.setConfig( "SubTransformations", transformationConfig );
  }
}
