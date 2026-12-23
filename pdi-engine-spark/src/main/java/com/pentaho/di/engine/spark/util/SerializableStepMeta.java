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

import com.pentaho.di.engine.spark.SystemManager;
import com.pentaho.di.engine.spark.impl.repository.TransformationRepository;
import org.pentaho.di.core.Const;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.logging.DefaultLogLevel;
import org.pentaho.di.core.variables.VariableSpace;
import org.pentaho.di.core.xml.XMLHandler;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.metastore.api.IMetaStore;
import org.w3c.dom.Document;
import org.w3c.dom.Node;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Objects;

import static java.util.stream.Collectors.toMap;

/**
 * Serialization-safe wrapper for stepMeta. Preserves parent transMeta if set.
 */
public class SerializableStepMeta implements Serializable {
  private static final long serialVersionUID = -922354736776016008L;
  private final org.pentaho.di.core.logging.LogLevel logLevel;
  private transient StepMeta stepMeta;

  public SerializableStepMeta( StepMeta stepMeta ) {
    this.stepMeta = Objects.requireNonNull( stepMeta );
    this.logLevel = DefaultLogLevel.getLogLevel();
  }

  public StepMeta getStepMeta() {
    return stepMeta;
  }

  private void writeObject( ObjectOutputStream oos ) throws IOException {
    oos.defaultWriteObject();
    try {
      TransMeta transMeta = stepMeta.getParentTransMeta();
      if ( transMeta == null ) {
        oos.writeObject( stepMeta.getXML() );
      } else {
        oos.writeObject( transMeta.getXML() );
        oos.writeObject( stepMeta.getName() );
        // Preserve transMeta environment
        oos.writeObject( StepEnvironment.create( transMeta ) );
        // TransformationRepository
        oos.writeObject(
          transMeta.getRepository() == null ? TransformationRepository.emptyRepository() : transMeta.getRepository() );
      }
    } catch ( KettleException e ) {
      throw new IOException( e );
    }
  }

  private void readObject( ObjectInputStream ois ) throws ClassNotFoundException, IOException {
    readObjectInternal( ois );
  }

  void readObjectInternal( ObjectInputStream ois ) throws ClassNotFoundException, IOException {
    SystemManager.getInstance().initializeOnce();

    ois.defaultReadObject();
    // Verify that system has initialized, since plugin registry will be accessed

    try {
      Document doc = XMLHandler.loadXMLString( (String) ois.readObject() );
      Node node;

      node = XMLHandler.getSubNode( doc, TransMeta.XML_TAG );
      if ( node != null ) {
        String stepName = (String) ois.readObject();
        StepEnvironment stepEnvironment = (StepEnvironment) ois.readObject();
        TransformationRepository transformationRepository = (TransformationRepository) ois.readObject();

        TransMeta transMeta = new TransMeta( node, null );
        transMeta.setLogLevel( logLevel );
        stepEnvironment.forEach( ( key, value ) -> transMeta.setVariable( key, Const.NVL( value, "" ) ) );
        stepMeta = Objects.requireNonNull( transMeta.findStep( stepName ) );

        //repository setting
        if ( !transformationRepository.isEmpty() ) {
          transMeta.setRepository( transformationRepository );
        }

        return;
      }
      node = XMLHandler.getSubNode( doc, StepMeta.XML_TAG );
      if ( node != null ) {
        stepMeta = new StepMeta( node, Collections.emptyList(), (IMetaStore) null );
        return;
      }

      throw new IOException( "Unable to read stepMeta" );
    } catch ( KettleException e ) {
      throw new IOException( e );
    }
  }

  /**
   * HashMap with fixed key-value types. Used to avoid generic nastiness with serialization.
   */
  private static class StepEnvironment extends HashMap<String, String> {
    private static final long serialVersionUID = 2751163280635171330L;

    static StepEnvironment create( VariableSpace variables ) {
      return Arrays.stream( variables.listVariables() )
        .collect( toMap( name -> name, variables::getVariable, ( l, r ) -> r, StepEnvironment::new ) );
    }
  }
}
