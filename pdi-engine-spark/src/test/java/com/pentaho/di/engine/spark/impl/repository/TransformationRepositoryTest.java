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

package com.pentaho.di.engine.spark.impl.repository;

import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.repository.StringObjectId;
import org.pentaho.di.trans.TransMeta;

import java.net.URL;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;


@RunWith( MockitoJUnitRunner.class )
public class TransformationRepositoryTest {

  private static final String TRANS_ID = "transformationId";
  private static final String REP_ID = "AEL_TRANSMETA_REPOSITORY";
  private static final String NOT_IMPLEMENTED_MSG = "Method not implemented";
  private TransMeta transMeta = null;
  private Transformation transformation = null;

  @Before
  public void before() throws Exception {
    URL url = getClass().getClassLoader().getResource( "fileInFilter.ktr" );
    transMeta = url != null ? new TransMeta( url.getFile() ) : new TransMeta();
    transformation = TransMetaConverter.convert( transMeta );
  }

  @Test
  public void testAdd() throws Exception {
    TransformationRepository repository = new TransformationRepository();
    repository.addTransformation( TRANS_ID, transformation );

    TransMeta transMetaReturned = repository.loadTransformation( new StringObjectId( TRANS_ID ), null );
    assertNotNull( transMetaReturned );
    assertArrayEquals( transMeta.getStepNames(), transMetaReturned.getStepNames() );
    assertEquals( REP_ID, repository.getName() );
    assertFalse( repository.isEmpty() );
  }

  @Test
  public void testEmpty() {
    TransformationRepository repository = TransformationRepository.emptyRepository();
    assertTrue( repository.isEmpty() );
  }

  @Test
  public void testNotImplemented() {
    TransformationRepository repository = new TransformationRepository();
    RuntimeException exception = assertThrows( RuntimeException.class, () -> repository.clearSharedObjectCache() );
    assertEquals( NOT_IMPLEMENTED_MSG, exception.getMessage() );
  }
}
