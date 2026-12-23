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

package com.pentaho.di.engine.spark.trans.adapters;

import org.pentaho.di.resource.ResourceEntry;
import org.pentaho.di.resource.ResourceReference;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.file.BaseFileMeta;

import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Finds the sub-transformation files (resource type ACTIONFILE) a transformation refers to, for the Spark engine.
 * <p>
 * File input and output steps ({@link BaseFileMeta}) are skipped: they never refer to a sub-transformation, and
 * asking them for their resource dependencies lists their files through PDI VFS on the client. For the Spark engine
 * those paths are resolved by Spark on the cluster (s3a, abfss, gs, dbfs, hdfs and plain paths), so the client must
 * not open them.
 */
public final class SubTransformationReferences {

  private SubTransformationReferences() {
  }

  /** @return the ACTIONFILE entries of all steps of the transformation */
  public static List<ResourceEntry> of( TransMeta transMeta ) {
    return transMeta.getSteps().stream()
      .flatMap( step -> of( transMeta, step ).stream() )
      .collect( Collectors.toList() );
  }

  /** @return the ACTIONFILE entries of one step; empty for file input and output steps */
  public static List<ResourceEntry> of( TransMeta transMeta, StepMeta stepMeta ) {
    if ( stepMeta.getStepMetaInterface() == null || stepMeta.getStepMetaInterface() instanceof BaseFileMeta ) {
      return Collections.emptyList();
    }
    List<ResourceReference> references = stepMeta.getStepMetaInterface().getResourceDependencies( transMeta, stepMeta );
    return references.stream()
      .flatMap( reference -> reference.getEntries().stream() )
      .filter( entry -> ResourceEntry.ResourceType.ACTIONFILE.equals( entry.getResourcetype() ) )
      .collect( Collectors.toList() );
  }
}
