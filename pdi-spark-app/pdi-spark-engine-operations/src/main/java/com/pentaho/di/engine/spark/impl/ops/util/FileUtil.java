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

package com.pentaho.di.engine.spark.impl.ops.util;

import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.pentaho.di.base.AbstractMeta;
import org.pentaho.di.connections.vfs.provider.ConnectionFileObject;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.vfs.AliasedFileObject;
import org.pentaho.di.core.vfs.KettleVFS;
import org.pentaho.di.i18n.BaseMessages;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Utility class for file/uri handling in SparkOperation classes.
 * Composed mostly of static methods for handling HDFS and S3 URI schemas, including variations used internally in PDI
 * <p>
 * Created by apreto on 2018/09/20
 */
public class FileUtil {

  private static final Class<?> PKG = FileUtil.class;

  private static final String ERROR_NO_RESOLVED_FILE_OBJECT = "FileUtil.Error.NoResolvedFileObject";
  private static final String ERROR_URI_NULL = "FileUtil.Error.UriNull";
  private static final String ERROR_FILE_OBJECT_NULL = "FileUtil.Error.FileObjectNull";
  private static final String ERROR_GETTING_FILE_OBJECT = "FileUtil.ErrorGettingFileObject";

  // URI schemes we know about
  public static final String FILE = "file";
  public static final String HDFS = "hdfs";
  public static final String S3A = "s3a";
  public static final String S3 = "s3";
  public static final String S3N = "s3n";
  public static final String GS = "gs";
  public static final String PVFS = "pvfs";
  public static final String HC = "hc";

  private static final String SLASH = "/";

  /**
   * Functional interface for translating URIs from one scheme to another.
   * Used to map URI schemes (e.g., pvfs, hc) to their appropriate forms for Spark.
   */
  @FunctionalInterface
  interface FileUriTranslator {
    /**
     * Translates a URI to the appropriate form.
     *
     * @param uri the URI to translate
     * @return the translated URI string
     * @throws FileSystemException if there is an error during translation
     */
    String translate( URI uri ) throws FileSystemException;
  }

  /**
   * Map of URI scheme to translator function
   */
  static Map<String, FileUriTranslator> mapTranslator = Map.ofEntries(
    Map.entry( PVFS, FileUtil::translatePvfs ),
    Map.entry( HC, FileUtil::translateHc )
  );

  private FileUtil() {
  }

  /**
   * Utility method to check if it is a S3 URI scheme (s3://, s3n://, s3a://)
   *
   * @param scheme - the URI scheme to be verified, as returned by URI.getScheme()
   * @return true if is S3, false otherwise
   */
  static boolean isS3URIScheme( String scheme ) {
    return S3N.equals( scheme ) || S3.equals( scheme ) || S3A.equals( scheme );
  }

  /**
   * Utility method to check if it is a S3 URI scheme (s3://, s3n://, s3a://)
   *
   * @param uri to be verified
   * @return true if is S3, false otherwise
   */
  static boolean isS3URI( URI uri ) {
    return uri != null && isS3URIScheme( uri.getScheme() );
  }

  /**
   * Utility method to check if it is a PVFS URI scheme (pvfs://)
   *
   * @param uri to be verified
   * @return true if is PVFS, false otherwise
   */
  public static boolean isPvfsUri( URI uri ) {
    return uri != null && PVFS.equals( uri.getScheme() );
  }

  /**
   * Utility method to check if it is a HC URI scheme (hc://)
   *
   * @param uri to be verified
   * @return true if is HC, false otherwise
   */
  public static boolean isHcUri( URI uri ) {
    return uri != null && HC.equals( uri.getScheme() );
  }

  /**
   * Utility method to translate S3 URI variations used internally by PDI to standard S3 uris as accepted by Spark.
   * Performs the following translations:
   * <ul>
   *   <li>{@code s3n://s3n/<bucket>/<object> -> s3n://<bucket>/<object>}</li>
   *   <li>{@code s3://s3/<bucket>/<object> -> s3://<bucket>/<object>}</li>
   *   <li>{@code s3://<awsKey>:<awsSecret>@s3/<bucket>/<object> -> s3://<bucket>/<object>}</li>
   * </ul>
   *
   * @param uri to be translated
   * @return if S3 URI, translates and returns a standard S3 URI. Otherwise returns original URI.
   */
  public static URI translateInternalS3URI( URI uri ) {
    if ( !isS3URI( uri ) ) {
      return uri;
    }

    // For S3 style URI, getHost() ends up to be first part of path (just after scheme), so either "s3n"/"s3" prefix
    // or bucket
    String host = uri.getHost();
    if ( S3N.equals( host ) || S3.equals( host ) ) {
      String path = uri.getPath();
      // check if "s3"/"s3n" host is our internal prefix (which can be removed), or just the bucket name.
      // do this by checking if path has at least 2 '/' chars (i.e., "/<bucket>/<object>" format.
      if ( ( path != null ) && path.split( SLASH ).length > 2 ) {
        // rip off s3n/s3 prefix of path, returns a new uri translated to format accepted by spark.
        // also rips off user/password (uri.getRawUserInfo(), not added to the generated URI)
        try {
          return new URI( uri.getScheme(), null, SLASH + uri.getPath(), uri.getFragment() );
        } catch ( URISyntaxException ex ) {
          return uri;
        }
      }
    }
    // no translation done, return original uri
    return uri;
  }

  /**
   * Utility method to translate S3 URI variations used internally by PDI to standard S3 uris as accepted by Spark.
   * See Javadoc for {@link FileUtil#translateInternalS3URI(URI)}.
   *
   * @param uri (String) to be translated
   * @return String with translated file. If S3 URI translates and returns a standard S3 URI in string format,
   * otherwise returns original String.
   */
  public static String translateInternalS3URI( String uri ) {
    if ( uri == null ) {
      return null;
    }
    URI uriObj = new Path( uri ).toUri();
    return isS3URI( uriObj ) ? translateInternalS3URI( uriObj ).toString() : uri;
  }

  /**
   * Translates a PVFS URI to a appropriate URI string for Spark
   *
   * @param pvfsUri   URI to translate
   * @return translated URI
   * @throws FileSystemException Thrown when there is an error translating Connection Name URIs
   */
  static String translatePvfs( URI pvfsUri ) throws FileSystemException {
    Objects.requireNonNull( pvfsUri, BaseMessages.getString( PKG, ERROR_URI_NULL, PVFS ) );

    try {
      FileObject fileObject = KettleVFS.getInstance().getFileObject( pvfsUri.toString() );
      return translatePvfsFileObject( fileObject );
    } catch ( KettleException e ) {
      throw new FileSystemException( BaseMessages.getString( PKG, ERROR_GETTING_FILE_OBJECT, pvfsUri ), e );
    }

  }

  /**
   * Translates a FileObject (potentially a PVFS ConnectionFileObject) to a URI string appropriate for Spark.
   * <p>
   * If the provided FileObject is a ConnectionFileObject, this method extracts the resolved provider file object
   * which contains the actual URI scheme (s3, gs, etc.). For regular FileObjects, it uses them directly.
   * <p>
   * The method performs automatic S3 scheme translation, converting "s3://" to "s3a://" since Hadoop filesystem
   * expects the s3a schema.
   *
   * @param pvfsFileObject the FileObject to translate, must not be null. Can be either a ConnectionFileObject
   *                       (which wraps PVFS connections) or a regular FileObject
   * @return the translated URI string suitable for Spark operations. For S3 URIs, the scheme will be converted
   * to s3a. For other schemes (gs, hdfs, file, etc.), the original URI is returned unchanged
   * @throws FileSystemException  if there's an error accessing the FileObject's URI information
   * @throws NullPointerException if pvfsFileObject is null
   * @see #translatePvfs(URI) for string-based PVFS URI translation
   */
  static String translatePvfsFileObject( FileObject pvfsFileObject ) throws FileSystemException {
    Objects.requireNonNull( pvfsFileObject, BaseMessages
        .getString( PKG, ERROR_FILE_OBJECT_NULL, PVFS ) );

    FileObject fo = ( pvfsFileObject instanceof ConnectionFileObject cfo )
      ? cfo.getResolvedFileObject() // provider file object which will return s3, gs, etc... URI schema
      : pvfsFileObject;

    String url = Optional.ofNullable( fo )
      .map( FileObject::getPublicURIString )
      .orElseThrow( () -> new FileSystemException(
          BaseMessages.getString( PKG, ERROR_NO_RESOLVED_FILE_OBJECT,
            pvfsFileObject.getPublicURIString() ) )
      );

    /*
     * TODO BACKLOG-46443
     * allow configuration for s3 -> s3a translation, so customers can use Amazon EMR's optimized S3 connector
     */
    // Translate all s3 -> s3a since the hadoop fs is expecting s3a schema.
    if ( isS3URI( fo.getURI() ) ) {
      url = url.replaceFirst( "(?)" + S3, S3A );
    }

    return url;
  }

  /**
   * Translates a HC URI to a appropriate URI string for Spark
   *
   * @param hcUri   URI to translate
   * @return translated URI
   * @throws FileSystemException Thrown when there is an error translating Connection Name URIs
   */
  static String translateHc( URI hcUri ) throws FileSystemException {
    Objects.requireNonNull( hcUri, BaseMessages.getString( PKG, ERROR_URI_NULL, HC ) );

    try {
      FileObject fileObject = KettleVFS.getInstance().getFileObject( hcUri.toString() );
      return translateHcFileObject( fileObject );
    } catch ( KettleException e ) {
      throw new FileSystemException( BaseMessages.getString( PKG, ERROR_GETTING_FILE_OBJECT, hcUri ), e );
    }
  }

  /**
   * Translates a FileObject (potentially a HC AliasedFileObject) to a URI string appropriate for Spark.
   * <p>
   * If the provided FileObject is an AliasedFileObject, this method extracts the original URI string
   * which contains the actual URI scheme (hdfs, etc.). For regular FileObjects, it uses them directly.
   * @param hcFileObject
   * @return the translated URI string suitable for Spark operations.
   * @throws FileSystemException
   * @see #translateHc(URI) for string-based HC URI translation
   */
  static String translateHcFileObject( FileObject hcFileObject ) throws FileSystemException {

    Objects.requireNonNull( hcFileObject, BaseMessages
      .getString( PKG, ERROR_FILE_OBJECT_NULL, HC ) );

    return ( hcFileObject instanceof AliasedFileObject afo )
      ? afo.getOriginalURIString() // provider file object which will return hdfs URI schema
      : hcFileObject.getPublicURIString();
  }

  /**
   * Translate a URI to the proper form needed by spark. Currently implemented translations are for PVFS and S3.
   *
   * @param uri       location to be translated
   * @param abstractMeta AbstractMeta object for environment substitution
   * @return translated location
   * @throws FileSystemException Thrown when there is an error translating Connection Name URIs
   */
  public static String translateUri( String uri, AbstractMeta abstractMeta ) throws FileSystemException {
    if ( abstractMeta != null ) {
      uri = abstractMeta.environmentSubstitute(uri);
    }
    String translatedUri = mapTranslateUri( uri );
    return translateInternalS3URI( translatedUri );
  }

  /**
   * Utility method to map a URI to a translated URI using the map of translators.
   *
   * @param uri to be translated
   * @return translated URI if a translator is found, original URI otherwise
   * @throws FileSystemException Thrown when there is an error translating Connection Name URIs
   */
  static String mapTranslateUri( String uri ) throws FileSystemException {
    URI uriObj = new Path( uri ).toUri();

    FileUriTranslator translator = uriObj.getScheme() != null
      ? FileUtil.mapTranslator.getOrDefault( uriObj.getScheme(), null )
      : null;
    if ( translator != null ) {
      return translator.translate( uriObj );
    }
    return uri;
  }

  /**
   * Utility method to translate URI variations used internally by PDI to uris that are accepted by Spark.
   *
   * @param uris (as String[]) to be translated
   * @param abstractMeta AbstractMeta object for environment substitution
   * @return String[] with translated files uris
   */
  public static String[] translateUris( String[] uris, AbstractMeta abstractMeta ) throws FileSystemException {
    if ( uris == null ) {
      return null;
    }

    List<String> translatedUris = new ArrayList<>();

    for ( String uri : uris ) {
      translatedUris.add( translateUri( uri, abstractMeta ) );
    }

    return translatedUris.toArray( new String[ uris.length ] );
  }

  /**
   * Uses Hadoop FS API to assert if a Hadoop-accepted path exists.
   * This can be hdfs://, s3:// local:// or anything else Spark can reach using Hadoop Filesystem.
   * Throws FileNotFoundException in case path does not exist, IOException (from Hadoop FS API) for other issues.
   */
  public static void assertHadoopPathExists( String uri, Configuration hadoopConfiguration ) throws IOException {
    URI uriObj = URI.create( uri );
    Path pathObj = new Path( uri );
    FileSystem fileSystem = FileSystem.get( uriObj, hadoopConfiguration );
    if ( !fileSystem.exists( pathObj ) ) {
      throw new FileNotFoundException( "Hadoop path " + uri + " does not exist" );
    }
  }
}
