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

import org.apache.spark.sql.SparkSession;
import org.apache.spark.api.java.JavaSparkContext;
import java.util.*;

/** S6: does each executor JVM run the license check, and does the executor role keep it from taking a slot? */
public class S6Job {
  public static void main( String[] args ) {
    SparkSession spark = SparkSession.builder().appName( "S6" ).getOrCreate();
    JavaSparkContext jsc = new JavaSparkContext( spark.sparkContext() );
    List<Integer> ids = new ArrayList<>();
    for ( int i = 0; i < 8; i++ ) {
      ids.add( i );
    }
    List<String> out = jsc.parallelize( ids, 8 ).map( (org.apache.spark.api.java.function.Function<Integer, String>) ( i -> {
      String jvm = java.lang.management.ManagementFactory.getRuntimeMXBean().getName();
      String role = System.getProperty( "helix.license.role" );
      try {
        org.pentaho.di.license.LicenseEnforcement.requireLicensed();
        return "OK   jvm=" + jvm + " role=" + role + " effective="
          + org.pentaho.di.license.LicenseEnforcement.effectiveRole();
      } catch ( Exception e ) {
        return "FAIL jvm=" + jvm + " role=" + role + " " + e.getClass().getSimpleName() + ": "
          + e.getMessage().split( "\n" )[0];
      }
    } ) ).collect();
    new TreeSet<>( out ).forEach( System.out::println );
    spark.stop();
  }
}
