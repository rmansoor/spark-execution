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

import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.pentaho.di.cluster.ClusterSchema;
import org.pentaho.di.cluster.SlaveServer;
import org.pentaho.di.core.Condition;
import org.pentaho.di.core.ProgressMonitorListener;
import org.pentaho.di.core.bowl.Bowl;
import org.pentaho.di.core.bowl.DefaultBowl;
import org.pentaho.di.core.database.DatabaseMeta;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.job.JobMeta;
import org.pentaho.di.partition.PartitionSchema;
import org.pentaho.di.repository.IRepositoryExporter;
import org.pentaho.di.repository.IRepositoryImporter;
import org.pentaho.di.repository.IRepositoryService;
import org.pentaho.di.repository.IUser;
import org.pentaho.di.repository.ObjectId;
import org.pentaho.di.repository.Repository;
import org.pentaho.di.repository.RepositoryBowl;
import org.pentaho.di.repository.RepositoryDirectoryInterface;
import org.pentaho.di.repository.RepositoryElementInterface;
import org.pentaho.di.repository.RepositoryElementMetaInterface;
import org.pentaho.di.repository.RepositoryMeta;
import org.pentaho.di.repository.RepositoryObject;
import org.pentaho.di.repository.RepositoryObjectType;
import org.pentaho.di.repository.RepositorySecurityManager;
import org.pentaho.di.repository.RepositorySecurityProvider;
import org.pentaho.di.shared.SharedObjects;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.metastore.api.IMetaStore;
import org.pentaho.platform.api.repository2.unified.IUnifiedRepository;

import java.io.Serializable;
import java.util.Calendar;
import java.util.HashMap;
import java.util.List;

/**
 * Repository used to pass transformation and sub-transformation objects
 * to the functions running kettle code in the executors
 */

public class TransformationRepository implements Repository, Serializable {
  private static final long serialVersionUID = 2637191551475687156L;
  private static final String REPOSITORY_NAME = "AEL_TRANSMETA_REPOSITORY";
  private static final String NOT_IMPLEMENTED_MSG = "Method not implemented";
  private HashMap<String, Transformation> transformations;

  public TransformationRepository() {
    transformations = new HashMap<>();
  }

  public TransformationRepository( boolean empty ) {
    if ( empty ) {
      transformations = new HashMap<>( 0 );
    } else {
      transformations = new HashMap<>();
    }
  }

  public static TransformationRepository emptyRepository() {
    return new TransformationRepository( true );
  }

  public boolean isEmpty() {
    return transformations.isEmpty();
  }

  //implemented methods
  public void addTransformation( String key, Transformation transMeta ) {
    transformations.put( key, transMeta );
  }

  @Override public String getName() {
    return REPOSITORY_NAME;
  }

  @Override public TransMeta loadTransformation( ObjectId objectId, String s ) throws KettleException {
    Transformation transformation = transformations.get( objectId.getId() );
    if ( transformation == null ) {
      return null;
    }
    return MetaHelper.getTransMeta( transformation, null );
  }

  @Override public RepositoryObject getObjectInformation( ObjectId objectId, RepositoryObjectType repositoryObjectType )
    throws KettleException {
    return null;
  }

  //not implemented methods
  @Override public String getVersion() {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public RepositoryMeta getRepositoryMeta() {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public IUser getUserInfo() {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public RepositorySecurityProvider getSecurityProvider() {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public RepositorySecurityManager getSecurityManager() {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public LogChannelInterface getLog() {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void connect( String s, String s1 ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void disconnect() {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public boolean isConnected() {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void init( RepositoryMeta repositoryMeta ) {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public boolean exists( String s, RepositoryDirectoryInterface repositoryDirectoryInterface,
                                   RepositoryObjectType repositoryObjectType ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public ObjectId getTransformationID( String s, RepositoryDirectoryInterface repositoryDirectoryInterface )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public ObjectId getJobId( String s, RepositoryDirectoryInterface repositoryDirectoryInterface )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void save( RepositoryElementInterface repositoryElementInterface, String s,
                              ProgressMonitorListener progressMonitorListener ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void save( RepositoryElementInterface repositoryElementInterface, String s,
                              ProgressMonitorListener progressMonitorListener, boolean b ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void save( RepositoryElementInterface repositoryElementInterface, String s, Calendar calendar,
                              ProgressMonitorListener progressMonitorListener, boolean b ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override
  public RepositoryDirectoryInterface getDefaultSaveDirectory( RepositoryElementInterface repositoryElementInterface )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public RepositoryDirectoryInterface getUserHomeDirectory() throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void clearSharedObjectCache() {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public TransMeta loadTransformation( String s, RepositoryDirectoryInterface repositoryDirectoryInterface,
                                                 ProgressMonitorListener progressMonitorListener, boolean b, String s1 )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void readTransSharedObjects( TransMeta transMeta ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override
  public ObjectId renameTransformation( ObjectId objectId, RepositoryDirectoryInterface repositoryDirectoryInterface,
                                        String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public ObjectId renameTransformation( ObjectId objectId, String s,
                                                  RepositoryDirectoryInterface repositoryDirectoryInterface, String s1 )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void deleteTransformation( ObjectId objectId ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public JobMeta loadJob( String s, RepositoryDirectoryInterface repositoryDirectoryInterface,
                                    ProgressMonitorListener progressMonitorListener, String s1 )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public JobMeta loadJob( ObjectId objectId, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void readJobMetaSharedObjects( JobMeta jobMeta ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override
  public ObjectId renameJob( ObjectId objectId, String s, RepositoryDirectoryInterface repositoryDirectoryInterface,
                             String s1 ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override
  public ObjectId renameJob( ObjectId objectId, RepositoryDirectoryInterface repositoryDirectoryInterface, String s )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void deleteJob( ObjectId objectId ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public DatabaseMeta loadDatabaseMeta( ObjectId objectId, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void deleteDatabaseMeta( String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public ObjectId[] getDatabaseIDs( boolean b ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public String[] getDatabaseNames( boolean b ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public List<DatabaseMeta> readDatabases() throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public ObjectId getDatabaseID( String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public ClusterSchema loadClusterSchema( ObjectId objectId, List<SlaveServer> list, String s )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public ObjectId[] getClusterIDs( boolean b ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public String[] getClusterNames( boolean b ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public ObjectId getClusterID( String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void deleteClusterSchema( ObjectId objectId ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public SlaveServer loadSlaveServer( ObjectId objectId, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public ObjectId[] getSlaveIDs( boolean b ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public String[] getSlaveNames( boolean b ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public List<SlaveServer> getSlaveServers() throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public ObjectId getSlaveID( String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void deleteSlave( ObjectId objectId ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public PartitionSchema loadPartitionSchema( ObjectId objectId, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public ObjectId[] getPartitionSchemaIDs( boolean b ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public String[] getPartitionSchemaNames( boolean b ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public ObjectId getPartitionSchemaID( String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void deletePartitionSchema( ObjectId objectId ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public RepositoryDirectoryInterface loadRepositoryDirectoryTree() throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public RepositoryDirectoryInterface findDirectory( String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public RepositoryDirectoryInterface findDirectory( ObjectId objectId ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void saveRepositoryDirectory( RepositoryDirectoryInterface repositoryDirectoryInterface )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void deleteRepositoryDirectory( RepositoryDirectoryInterface repositoryDirectoryInterface )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public ObjectId renameRepositoryDirectory( ObjectId objectId,
                                                       RepositoryDirectoryInterface repositoryDirectoryInterface,
                                                       String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public RepositoryDirectoryInterface createRepositoryDirectory(
    RepositoryDirectoryInterface repositoryDirectoryInterface, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public String[] getTransformationNames( ObjectId objectId, boolean b ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public List<RepositoryElementMetaInterface> getJobObjects( ObjectId objectId, boolean b )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public List<RepositoryElementMetaInterface> getTransformationObjects( ObjectId objectId, boolean b )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public List<RepositoryElementMetaInterface> getJobAndTransformationObjects( ObjectId objectId, boolean b )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public String[] getJobNames( ObjectId objectId, boolean b ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public String[] getDirectoryNames( ObjectId objectId ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public ObjectId insertLogEntry( String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void insertStepDatabase( ObjectId objectId, ObjectId objectId1, ObjectId objectId2 )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void insertJobEntryDatabase( ObjectId objectId, ObjectId objectId1, ObjectId objectId2 )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override
  public void saveConditionStepAttribute( ObjectId objectId, ObjectId objectId1, String s, Condition condition )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public Condition loadConditionFromStepAttribute( ObjectId objectId, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public boolean getStepAttributeBoolean( ObjectId objectId, int i, String s, boolean b )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public boolean getStepAttributeBoolean( ObjectId objectId, int i, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public boolean getStepAttributeBoolean( ObjectId objectId, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public long getStepAttributeInteger( ObjectId objectId, int i, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public long getStepAttributeInteger( ObjectId objectId, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public String getStepAttributeString( ObjectId objectId, int i, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public String getStepAttributeString( ObjectId objectId, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void saveStepAttribute( ObjectId objectId, ObjectId objectId1, int i, String s, String s1 )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void saveStepAttribute( ObjectId objectId, ObjectId objectId1, String s, String s1 )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void saveStepAttribute( ObjectId objectId, ObjectId objectId1, int i, String s, boolean b )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void saveStepAttribute( ObjectId objectId, ObjectId objectId1, String s, boolean b )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void saveStepAttribute( ObjectId objectId, ObjectId objectId1, int i, String s, long l )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void saveStepAttribute( ObjectId objectId, ObjectId objectId1, String s, long l )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void saveStepAttribute( ObjectId objectId, ObjectId objectId1, int i, String s, double v )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void saveStepAttribute( ObjectId objectId, ObjectId objectId1, String s, double v )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public int countNrStepAttributes( ObjectId objectId, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public int countNrJobEntryAttributes( ObjectId objectId, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public boolean getJobEntryAttributeBoolean( ObjectId objectId, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public boolean getJobEntryAttributeBoolean( ObjectId objectId, int i, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public boolean getJobEntryAttributeBoolean( ObjectId objectId, String s, boolean b )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public long getJobEntryAttributeInteger( ObjectId objectId, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public long getJobEntryAttributeInteger( ObjectId objectId, int i, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public String getJobEntryAttributeString( ObjectId objectId, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public String getJobEntryAttributeString( ObjectId objectId, int i, String s ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void saveJobEntryAttribute( ObjectId objectId, ObjectId objectId1, int i, String s, String s1 )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void saveJobEntryAttribute( ObjectId objectId, ObjectId objectId1, String s, String s1 )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void saveJobEntryAttribute( ObjectId objectId, ObjectId objectId1, int i, String s, boolean b )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void saveJobEntryAttribute( ObjectId objectId, ObjectId objectId1, String s, boolean b )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void saveJobEntryAttribute( ObjectId objectId, ObjectId objectId1, int i, String s, long l )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void saveJobEntryAttribute( ObjectId objectId, ObjectId objectId1, String s, long l )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override
  public DatabaseMeta loadDatabaseMetaFromStepAttribute( ObjectId objectId, String s, List<DatabaseMeta> list )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void saveDatabaseMetaStepAttribute( ObjectId objectId, ObjectId objectId1, String s,
                                                       DatabaseMeta databaseMeta ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public DatabaseMeta loadDatabaseMetaFromJobEntryAttribute( ObjectId objectId, String s, String s1,
                                                                       List<DatabaseMeta> list )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public DatabaseMeta loadDatabaseMetaFromJobEntryAttribute( ObjectId objectId, String s, int i, String s1,
                                                                       List<DatabaseMeta> list )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void saveDatabaseMetaJobEntryAttribute( ObjectId objectId, ObjectId objectId1, String s, String s1,
                                                           DatabaseMeta databaseMeta ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override
  public void saveDatabaseMetaJobEntryAttribute( ObjectId objectId, ObjectId objectId1, int i, String s, String s1,
                                                 DatabaseMeta databaseMeta ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public void undeleteObject( RepositoryElementMetaInterface repositoryElementMetaInterface )
    throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public List<Class<? extends IRepositoryService>> getServiceInterfaces() throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public IRepositoryService getService( Class<? extends IRepositoryService> aClass ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public boolean hasService( Class<? extends IRepositoryService> aClass ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public String getConnectMessage() {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public String[] getJobsUsingDatabase( ObjectId objectId ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public String[] getTransformationsUsingDatabase( ObjectId objectId ) throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public IRepositoryImporter getImporter() {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public IRepositoryExporter getExporter() throws KettleException {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public IMetaStore getRepositoryMetaStore() {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override public IUnifiedRepository getUnderlyingRepository() {
    throw new SparkEngineException( NOT_IMPLEMENTED_MSG );
  }

  @Override
  public Bowl getBowl() {
    return DefaultBowl.getInstance();
  }
}
