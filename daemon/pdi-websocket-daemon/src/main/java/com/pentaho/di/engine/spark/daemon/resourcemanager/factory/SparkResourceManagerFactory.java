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

package com.pentaho.di.engine.spark.daemon.resourcemanager.factory;

import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import com.pentaho.di.engine.spark.daemon.resourcemanager.ResourceManagerType;
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.DefaultSparkResourceManagerService;
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.KubernetesSparkResourceManagerService;
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.SparkResourceManagerService;
import com.pentaho.di.engine.spark.daemon.resourcemanager.kubernetes.KubernetesSparkUtils;
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.YarnSparkResourceManagerService;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Spring {@link org.springframework.context.annotation.Configuration} factory responsible
 * for providing the appropriate {@link SparkResourceManagerService} bean based on the
 * configured Spark master URL.
 * <p>
 * This factory inspects the {@code sparkMaster} property from {@link ApplicationProperties}
 * and creates the corresponding SparkResourceManager.
 *
 * @author Hoth Team
 * @see ResourceManagerType#fromSparkMaster(String)
 * @see KubernetesSparkResourceManagerService
 * @see YarnSparkResourceManagerService
 * @see DefaultSparkResourceManagerService
 */
@Configuration
public class SparkResourceManagerFactory {

  /**
   * Provides a {@link SparkResourceManagerService} bean based on the Spark master URL.
   *
   * @param config the {@link ApplicationProperties} containing Spark configuration including {@code sparkMaster}
   * @return the appropriate {@link SparkResourceManagerService} implementation for the deployment mode
   */
  @Bean
  public SparkResourceManagerService sparkResourceManagerService( ApplicationProperties config ) {
    return switch ( ResourceManagerType.fromSparkMaster( config.getSparkMaster() ) ) {
      case KUBERNETES -> new KubernetesSparkResourceManagerService( config, new KubernetesSparkUtils() );
      case YARN       -> new YarnSparkResourceManagerService();
      default         -> new DefaultSparkResourceManagerService();
    };
  }
}
