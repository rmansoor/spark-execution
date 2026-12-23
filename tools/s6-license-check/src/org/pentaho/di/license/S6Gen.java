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

package org.pentaho.di.license;

import java.util.Arrays;
import java.util.UUID;

/** Writes an unbound v4 activation with plugin.spark-engine and a folder-counted limit of 1 process. */
public class S6Gen {
  public static void main( String[] args ) throws Exception {
    long start = 1_700_000_000_000L;
    EntitlementGrant core = new EntitlementGrant( EntitlementId.CORE, start, 0 );
    EntitlementGrant spark = new EntitlementGrant( EntitlementId.of( "plugin.spark-engine" ), start, 0 );
    LicensePayload payload = LicensePayload.withEntitlements( UUID.randomUUID(), "S6 test", "ee", start, 0,
      InstanceLimit.of( 1, InstanceLimit.Counting.FOLDER, false ), false, UUID.randomUUID(), 1,
      args.length > 1 && args[1].equals( "nospark" ) ? Arrays.asList( core ) : Arrays.asList( core, spark ) );
    String text = Activation.sign( payload, UUID.randomUUID(), start, null, TestKeys.devPrivateKey() ).encode();
    java.nio.file.Files.writeString( java.nio.file.Paths.get( args[0] ), text );
  }
}
