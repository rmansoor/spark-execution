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

package com.pentaho.di.engine.spark.daemon.resourcemanager.kubernetes;

import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import com.pentaho.di.engine.spark.daemon.spark.DaemonException;
import io.fabric8.kubernetes.client.KubernetesClient;
import org.apache.spark.SparkConf;
import org.apache.spark.deploy.k8s.Config;
import org.apache.spark.deploy.k8s.KubernetesUtils;
import org.apache.spark.deploy.k8s.SparkKubernetesClientFactory;
import scala.Option;

import java.util.Map;

/**
 * Utility methods for building {@link SparkConf} instances from daemon configuration
 * and for opening {@link KubernetesClient} connections.
 *
 * @author Hoth Team
 */
public class KubernetesSparkUtils {

  private static final String SPARK_KUBERNETES_PREFIX = "spark.kubernetes";
  private static final String KUBERNETES_CLIENT_TYPE_SUBMISSION = "Submission";

  /**
   * Opens a {@link KubernetesClient} for the given namespace using the Spark submission
   * client type.
   * <p>
   * Authentication and TLS properties are pulled from {@code application.properties} via
   * {@link #buildSparkConfFromProperties}; the master URL is read from
   * {@link ApplicationProperties#getSparkMaster()}. 
   *
   * @param config    daemon application properties
   * @param namespace Kubernetes namespace to scope the client to
   * @return an open {@link KubernetesClient}; caller is responsible for closing it
   * @throws DaemonException if the {@code Submission} client type cannot be resolved
   */
  public KubernetesClient createKubernetesClient( ApplicationProperties config, String namespace ) {
    return invokeFactory(
      KubernetesUtils.parseMasterUrl( config.getSparkMaster() ),
      namespace,
      buildSparkConfFromProperties( config ) );
  }

  /**
   * Delegates to {@link SparkKubernetesClientFactory#createKubernetesClient}.
   * Package-private to allow test subclasses to override without requiring {@code mockStatic}
   * on a third-party Scala class.
   *
   * @param masterUrl parsed Kubernetes API server URL (e.g. {@code https://k8s-host:6443})
   * @param namespace Kubernetes namespace to scope the client to
   * @param sparkConf SparkConf with {@code spark.kubernetes.*} properties including auth
   * @return an open {@link KubernetesClient}; caller is responsible for closing it
   * @throws DaemonException if the Submission client type cannot be resolved
   */
  KubernetesClient invokeFactory( String masterUrl, String namespace, SparkConf sparkConf ) {
    var clientType = SparkKubernetesClientFactory.ClientType$.MODULE$.withName( KUBERNETES_CLIENT_TYPE_SUBMISSION );
    if ( clientType == null ) {
      throw new DaemonException(
        "Failed to resolve Kubernetes ClientType for '" + KUBERNETES_CLIENT_TYPE_SUBMISSION + "'. "
          + "The ClientType enum may not contain a 'Submission' variant.", null );
    }
    return SparkKubernetesClientFactory.createKubernetesClient(
      masterUrl,
      Option.apply( namespace ),
      Config.KUBERNETES_AUTH_SUBMISSION_CONF_PREFIX(),
      clientType,
      sparkConf,
      Option.empty() );
  }

  /**
   * Builds a {@link SparkConf} populated with {@code spark.kubernetes.*} properties from
   * {@code application.properties}. Used by the pod status listener (ongoing monitoring)
   * and by other Kubernetes resource management operations (e.g. cancel).
   *
   * @param applicationProperties the daemon application properties; may be {@code null}
   * @return a {@link SparkConf} containing all {@code spark.kubernetes.*} property entries
   */
  public SparkConf buildSparkConfFromProperties( ApplicationProperties applicationProperties ) {
    SparkConf sparkConf = new SparkConf();
    Map<String, String> sparkProps = applicationProperties != null
      ? applicationProperties.userDefinedSparkProperties() : null;
    if ( sparkProps != null ) {
      sparkProps.entrySet().stream()
        .filter( e -> e.getKey().startsWith( SPARK_KUBERNETES_PREFIX ) )
        .forEach( e -> sparkConf.set( e.getKey(), e.getValue() ) );
    }
    return sparkConf;
  }
}
