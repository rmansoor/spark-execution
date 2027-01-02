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

package com.pentaho.di.engine.spark.daemon.validation;

import com.pentaho.di.engine.spark.daemon.config.MessageLoader;
import jakarta.validation.ConstraintValidatorContext;
import org.apache.commons.beanutils.BeanUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Validator for Spark archive directory names based on Spark master and deploy mode.
 */
public class ArchivesValidator {
  private static final Logger LOG = LoggerFactory.getLogger( ArchivesValidator.class );

  private static final String TEST_MODULE = "validation.module.archives";
  private static final String ARCHIVE_DIR_NAME_METASTORE_WARN_NOT_REQUIRED = "archiveDirNameMetastore.warn.notRequired";
  private static final String ARCHIVE_DIR_NAME_EXECUTOR_WARN_NOT_REQUIRED = "archiveDirExecutors.warn.notRequired";
  private static final String LOCAL_MASTER_CLUSTER_DEPLOY_MODE_COMBINATION_NOT_SUPPORTED =
    "localMaster.clusterDeployMode.warn.notSupported";
  private static final String ARCHIVE_DIR_NAME_METASTORE_ERROR_MISSING = "archiveDirNameMetastore.error.missing";
  private static final String ARCHIVE_DIR_NAME_EXECUTOR_ERROR_MISSING = "archiveDirExecutor.error.missing";
  private static final String KUBERNETES_IMAGE_ARCHIVES_NOT_REQUIRED = "archives.info.kubernetesImage";
  private static final String DATABRICKS_ARCHIVES_NOT_REQUIRED = "archives.info.databricks";
  static final String BEAN_KUBERNETES_IMAGE_SPARK_APP = "kubernetesImageSparkApp";
  private static final String KUBERNETES_MASTER_PREFIX = "k8s://";
  private static final String SPARK_ARCHIVE_DIRECTORY_NANE_DELIMINATOR = "#";
  private static final String SPARK_ARCHIVE_DIRECTORY_NANE_REGEX_END = "(?:[,\\s]|$)";
  private static final String LOCAL_MODE = "local";
  private static final String CLIENT_MODE = "client";
  private static final String CLUSTER_MODE = "cluster";

  private ArchivesValidator() {
    throw new IllegalStateException( "Utility class" );
  }

  /**
   * Validates Spark archive directory names based on Spark master and deploy mode.
   *
   * @param obj                        The object to validate.
   * @param constraintValidatorContext The constraint validator context.
   * @param messages                   The message loader for localization.
   * @return true if valid, false otherwise.
   */
  public static boolean isValid( Object obj, ConstraintValidatorContext constraintValidatorContext,
                                 MessageLoader messages ) {
    boolean valid = true;
    try {
      //disable default message constraint
      constraintValidatorContext.disableDefaultConstraintViolation();

      String sparkMaster = BeanUtils.getProperty( obj, ValidatorHelper.BEAN_SPARK_MASTER );
      String sparkDeployMode = BeanUtils.getProperty( obj, ValidatorHelper.BEAN_SPARK_DEPLOY_MODE );

      LOG.debug( messages.get( ValidatorHelper.VLD_START_DBG_MSG, messages.get( TEST_MODULE ) ) );

      String imageSparkApp = BeanUtils.getProperty( obj, BEAN_KUBERNETES_IMAGE_SPARK_APP );
      if ( "databricks".equalsIgnoreCase( sparkMaster ) ) {
        // the staged bundle's init script unpacks both assemblies on every node (ArtifactStager)
        LOG.info( messages.get( DATABRICKS_ARCHIVES_NOT_REQUIRED ) );
      } else if ( isKubernetesMaster( sparkMaster ) && imageSparkApp != null && !imageSparkApp.isBlank() ) {
        // The container image carries PDI, with both assemblies unpacked in the Spark working directory
        // (assemblies/k8s-image). Nothing has to be shipped with spark.archives.
        LOG.info( messages.get( KUBERNETES_IMAGE_ARCHIVES_NOT_REQUIRED ) );
      } else if ( isLocalMaster( sparkMaster ) && isClientDeployMode( sparkDeployMode ) ) {
        warnDirNameExecutor( messages );
        warnDirNameMetastore( messages );
      } else if ( isLocalMaster( sparkMaster ) && isClusterDeployMode( sparkDeployMode ) ) {
        warnLocalMasterClusterDeployMode( messages );
      } else if ( isRemoteMaster( sparkMaster ) && isClientDeployMode( sparkDeployMode ) ) {
        valid = isValidDirNameExecutor( obj, valid, constraintValidatorContext, messages );
        warnDirNameMetastore( messages );
      } else if ( isRemoteMaster( sparkMaster ) && isClusterDeployMode( sparkDeployMode ) ) {
        valid = isValidDirNameExecutor( obj, valid, constraintValidatorContext, messages );
        valid = isValidDirNameMetastore( obj, valid, constraintValidatorContext, messages );
      } // NOTE: else case not possible due to prior validation by ListValuesValidator

      LOG.debug( messages.get( ValidatorHelper.VLD_END_DGB_MSG, messages.get( TEST_MODULE ),
        ValidatorHelper.getTestResult( valid ) ) );
    } catch ( ReflectiveOperationException ex ) {
      LOG.error( messages.get( ValidatorHelper.UNEXPECTED_ERROR ), ex );
      constraintValidatorContext.buildConstraintViolationWithTemplate( ex.getMessage() )
        .addConstraintViolation();
      valid = false;
    }
    return valid;
  }

  /**
   * Logs a warning that the metastore archive directory name is not required.
   *
   * @param messages The message loader for localization.
   */
  protected static void warnDirNameMetastore( MessageLoader messages ) {
    LOG.warn( messages.get( ARCHIVE_DIR_NAME_METASTORE_WARN_NOT_REQUIRED ) );
  }

  /**
   * Logs a warning that the executor archive directory name is not required.
   *
   * @param messages The message loader for localization.
   */
  protected static void warnDirNameExecutor( MessageLoader messages ) {
    LOG.warn( messages.get( ARCHIVE_DIR_NAME_EXECUTOR_WARN_NOT_REQUIRED ) );
  }

  /**
   * Logs a warning that the combination of local master and cluster deploy mode is not supported.
   *
   * @param messages The message loader for localization.
   */
  protected static void warnLocalMasterClusterDeployMode( MessageLoader messages ) {
    LOG.warn( messages.get( LOCAL_MASTER_CLUSTER_DEPLOY_MODE_COMBINATION_NOT_SUPPORTED ) );
  }

  /**
   * Checks if the Spark master is a Kubernetes cluster.
   *
   * @param master The Spark master string.
   * @return true for {@code k8s://...}
   */
  protected static boolean isKubernetesMaster( String master ) {
    return master != null && master.startsWith( KUBERNETES_MASTER_PREFIX );
  }

  /**
   * Checks if the Spark master is in local mode.
   *
   * @param master The Spark master string.
   * @return true if local mode, false otherwise.
   */
  protected static boolean isLocalMaster( String master ) {
    return master != null && master.startsWith( LOCAL_MODE );
  }

  /**
   * Checks if the Spark master is not in local mode.
   *
   * @param master The Spark master string.
   * @return true if remote mode, false otherwise.
   */
  protected static boolean isRemoteMaster( String master ) {
    return master != null && !isLocalMaster( master );
  }

  /**
   * Checks if the Spark deploy mode is cluster.
   *
   * @param deployMode The Spark deploy mode string.
   * @return true if cluster mode, false otherwise.
   */
  protected static boolean isClusterDeployMode( String deployMode ) {
    return Objects.equals( deployMode, CLUSTER_MODE );
  }

  /**
   * Checks if the Spark deploy mode is client.
   *
   * @param deployMode The Spark deploy mode string.
   * @return true if client mode, false otherwise.
   */
  protected static boolean isClientDeployMode( String deployMode ) {
    return Objects.equals( deployMode, CLIENT_MODE );
  }

  /**
   * Validates the executor archive directory name.
   *
   * @param obj                        The object to validate.
   * @param valid                      The current validity state.
   * @param constraintValidatorContext The constraint validator context.
   * @param messages                   The message loader for localization.
   * @return true if valid, false otherwise.
   */
  protected static boolean isValidDirNameExecutor( Object obj,
                                                   boolean valid, ConstraintValidatorContext constraintValidatorContext,
                                                   MessageLoader messages ) throws ReflectiveOperationException {
    return isValidDirName( obj, ValidatorHelper.BEAN_SPARK_ARCHIVES,
      ValidatorHelper.BEAN_ARCHIVE_DIR_NAME_EXECUTOR, ARCHIVE_DIR_NAME_EXECUTOR_ERROR_MISSING,
      ValidatorHelper.PRPTY_ARCHIVE_DIR_NAME_EXECUTOR, valid,
      constraintValidatorContext, messages );
  }

  /**
   * Validates the metastore archive directory name.
   *
   * @param obj                        The object to validate.
   * @param valid                      The current validity state.
   * @param constraintValidatorContext The constraint validator context.
   * @param messages                   The message loader for localization.
   * @return true if valid, false otherwise.
   */
  protected static boolean isValidDirNameMetastore( Object obj,
                                                    boolean valid,
                                                    ConstraintValidatorContext constraintValidatorContext,
                                                    MessageLoader messages ) throws ReflectiveOperationException {
    return isValidDirName( obj, ValidatorHelper.BEAN_SPARK_ARCHIVES,
      ValidatorHelper.BEAN_ARCHIVE_DIR_NAME_METASTORE, ARCHIVE_DIR_NAME_METASTORE_ERROR_MISSING,
      ValidatorHelper.PRPTY_ARCHIVE_DIR_NAME_METASTORE, valid,
      constraintValidatorContext, messages );
  }

  /**
   * Creates a regex pattern to match the specified directory name in Spark archives.
   *
   * @param dirName The directory name to match.
   * @return The compiled regex pattern.
   */
  protected static Pattern createDirNamePattern( String dirName ) {
    // Escapes dirName for regexDirName safety
    String regexDirName = SPARK_ARCHIVE_DIRECTORY_NANE_DELIMINATOR
      + Pattern.quote( dirName )
      + SPARK_ARCHIVE_DIRECTORY_NANE_REGEX_END;
    return Pattern.compile( regexDirName );
  }

  /**
   * Validates the specified directory name in Spark archives.
   *
   * @param obj                        The object to validate.
   * @param beanFieldSubstring         The bean field containing Spark archives.
   * @param beanFieldValue             The bean field containing the directory name to validate.
   * @param errorMsg                   The error message key for violations.
   * @param propertyField              The property field name for logging.
   * @param valid                      The current validity state.
   * @param constraintValidatorContext The constraint validator context.
   * @param messages                   The message loader for localization.
   * @return true if valid, false otherwise.
   */
  @SuppressWarnings( "java:S107" )
  private static boolean isValidDirName( Object obj, String beanFieldSubstring, String beanFieldValue, String errorMsg,
                                         String propertyField,
                                         boolean valid, ConstraintValidatorContext constraintValidatorContext,
                                         MessageLoader messages ) throws ReflectiveOperationException {
    String valueSparkArchives = BeanUtils.getProperty( obj, beanFieldSubstring );
    Pattern patternDirName = createDirNamePattern( BeanUtils.getProperty( obj, beanFieldValue ) );
    boolean testValidation =
      ValidatorHelper.verifyMatchesPattern( valueSparkArchives, patternDirName,
        messages.get( errorMsg, ValidatorHelper.PRPTY_SPARK_ARCHIVES ),
        constraintValidatorContext );
    LOG.debug( messages
      .get( ValidatorHelper.TST_RSLT_DBG_MSG, propertyField, ValidatorHelper.getTestResult( testValidation ) ) );
    LOG.debug( messages
      .get( ValidatorHelper.TST_RSLT_DBG_MSG, ValidatorHelper.PRPTY_SPARK_ARCHIVES,
        ValidatorHelper.getTestResult( testValidation ) ) );
    return testValidation ? valid : testValidation;
  }
}
