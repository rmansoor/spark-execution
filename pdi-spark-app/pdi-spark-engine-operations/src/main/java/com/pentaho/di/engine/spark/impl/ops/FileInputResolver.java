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

package com.pentaho.di.engine.spark.impl.ops;

import com.google.common.base.Preconditions;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.impl.ops.util.FileUtil;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.api.java.JavaSparkContext;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.variables.VariableSpace;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.file.BaseFileInputMeta;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.google.common.base.Strings.isNullOrEmpty;
import static java.util.Collections.emptyList;
import static java.util.Collections.singletonList;
import static java.util.regex.Pattern.matches;


/**
 * Class for resolving the set of files referred to in a TextFileInputMeta.
 * <p>
 * Entry point is the static {@link FileInputResolver##getFiles(VariableSpace, BaseFileInputMeta, JavaSparkContext)}  }
 * <p>
 * Behavior should be mostly consistent with file resolution in legacy kettle using BaseFileInputMeta.getFileInputList.
 * This implementation avoids any dependence on KettleVFS, which causes some issues on cluster (e.g. BACKLOG-19243)
 */
class FileInputResolver {
  private static final Class<?> PKG = FileInputResolver.class;
  private static final LogChannelInterface LOG = new LogChannel( FileInputResolver.class );
  //messages
  private static final String REQUIRED_FILE_NOT_FOUND = "FileInputResolver.RequiredFileNotFound";
  private static final String UNKNOWN = "FileInputResolver.Unknown";
  private static final String CREATING_RESOLVER = "FileInputResolver.CreatingResolver";
  private static final String RESOLVER_CONFIG = "FileInputResolver.ResolverConfiguration";
  private static final String URI_INFO = "FileInputResolver.URIInfo";
  private static final String REFERS_TO_DIR = "FileInputResolver.RefersToDirectory";
  private static final String INCLUDE_REGEX = "FileInputResolver.IncludeRegex";
  private static final String EXCLUDE_REGEX = "FileInputResolver.ExcludeRegex";
  private static final String REQUIRED_FLAG = "FileInputResolver.RequiredFlag";
  private static final String INCLUDE_SUBDIRS = "FileInputResolver.IncludeSubdirectories";
  private static final String INIT_FILESYSTEM_SCHEME = "FileInputResolver.InitializingFilesystemScheme";
  private static final String USING_LOCAL_FILESYSTEM = "FileInputResolver.UsingLocalFilesystem";
  private static final String USING_FILESYSTEM_FOR_SCHEME = "FileInputResolver.UsingFilesystemForScheme";
  private static final String USING_DEFAULT_FILESYSTEM = "FileInputResolver.UsingDefaultFilesystem";
  private static final String FAILED_INIT_FILESYSTEM_PATH = "FileInputResolver.FailedInitFilesystemPath";
  private static final String RESOLVER_CREATED = "FileInputResolver.ResolverCreated";
  private static final String GETTING_FILES_FOR_STEP = "FileInputResolver.GettingFilesForStep";
  private static final String RESOLVING_FILES = "FileInputResolver.ResolvingFiles";
  private static final String CREATING_RESOLVERS = "FileInputResolver.CreatingResolvers";
  private static final String CREATED_RESOLVERS = "FileInputResolver.CreatedResolvers";
  private static final String PROCESSING_RESOLVERS = "FileInputResolver.ProcessingResolvers";
  private static final String RESOLVER_FOUND_STATUSES = "FileInputResolver.ResolverFoundStatuses";
  private static final String FILTERING_DIRECTORY = "FileInputResolver.FilteringDirectory";
  private static final String FILE_EXCLUDED = "FileInputResolver.FileExcluded";
  private static final String RESOLVED_FILES = "FileInputResolver.ResolvedFiles";
  private static final String RESOLVED_FILES_LIST = "FileInputResolver.ResolvedFilesList";
  private static final String TRANSLATING_FILENAMES = "FileInputResolver.TranslatingFilenames";
  private static final String CREATING_RESOLVER_ENTRY = "FileInputResolver.CreatingResolverEntry";
  private static final String LISTING_STATUS = "FileInputResolver.ListingStatus";
  private static final String FILESYSTEM_OBTAINED = "FileInputResolver.FilesystemObtained";
  private static final String FOUND_STATUS_ENTRIES = "FileInputResolver.FoundStatusEntries";
  private static final String SCANNING_SUBDIRS = "FileInputResolver.ScanningSubdirectories";
  private static final String SCANNING_SUBDIR = "FileInputResolver.ScanningSubdirectory";
  private static final String FOUND_FILES_IN_SUBDIRS = "FileInputResolver.FoundFilesInSubdirectories";
  private static final String TOTAL_STATUS_ENTRIES = "FileInputResolver.TotalStatusEntries";
  private static final String FILE_NOT_FOUND_NOT_REQUIRED = "FileInputResolver.FileNotFoundNotRequired";
  private static final String FAILED_GET_STATUS = "FileInputResolver.FailedGetStatus";
  private static final String FOUND_FILE = "FileInputResolver.FoundFile";
  private static final String RECURSING_DIRECTORY = "FileInputResolver.RecursingDirectory";
  private static final String FOUND_FILES_IN_DIR = "FileInputResolver.FoundFilesInDirectory";
  private static final String ERROR_RECURSING_DIR = "FileInputResolver.ErrorRecursingDirectory";
  private static final String EVALUATING_FILE = "FileInputResolver.EvaluatingFile";

  private static final String FILE = "file";
  private static final String STATUS_PATH_FORMAT = "%s:%s";
  private static final String DEFAULT_REGEX = ".*";

  private final Supplier<FileSystem> fileSystemSupplier;

  // these 5 attributes map to those maintained by separate arrays
  // in BaseFileInputMeta.inputFiles.
  private final String path;
  private final URI uri;
  private final String includeRegex;
  private final String excludeRegex;
  private final boolean required;
  private final boolean subdirs;

  private final boolean refersToDir; // true if the inputfile from the meta refers to a directory.

  private FileInputResolver( String path, String includeRegex,
                             String excludeRegex, boolean required, boolean subdirs,
                             JavaSparkContext context ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_RESOLVER, path ) );

    this.path = path;
    this.uri = new Path( path ).toUri();
    this.refersToDir = subdirs || !isNullOrEmpty( includeRegex )
      || !isNullOrEmpty( excludeRegex );
    this.includeRegex = isNullOrEmpty( includeRegex ) ? DEFAULT_REGEX : includeRegex;
    this.excludeRegex = excludeRegex;
    this.required = required;
    this.subdirs = subdirs;

    LOG.logRowlevel( BaseMessages.getString( PKG, RESOLVER_CONFIG ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, URI_INFO, uri ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, REFERS_TO_DIR, refersToDir ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, INCLUDE_REGEX, this.includeRegex ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, EXCLUDE_REGEX, isNullOrEmpty( excludeRegex ) ? "(none)" : excludeRegex ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, REQUIRED_FLAG, required ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, INCLUDE_SUBDIRS, subdirs ) );

    fileSystemSupplier = Suppliers.memoize( () -> {
      try {
        String scheme = uri.getScheme();
        LOG.logRowlevel( BaseMessages.getString( PKG, INIT_FILESYSTEM_SCHEME, scheme ) );

        if ( scheme == null || scheme.equals( FILE ) ) {
          LOG.logRowlevel( BaseMessages.getString( PKG, USING_LOCAL_FILESYSTEM ) );
          return FileSystem.getLocal( context.hadoopConfiguration() );
        } else {
          LOG.logRowlevel( BaseMessages.getString( PKG, USING_FILESYSTEM_FOR_SCHEME, scheme ) );
          return FileSystem.get( uri, context.hadoopConfiguration() ); // get filesystem implementation for specific uri
        }
      } catch ( IOException e ) {
        LOG.logError( BaseMessages.getString( PKG, FAILED_INIT_FILESYSTEM_PATH, path ), e );
        throw new SparkEngineException( e );
      }
    } );

    LOG.logRowlevel( BaseMessages.getString( PKG, RESOLVER_CREATED ) );
  }

  /**
   * Returns a list of strings for the paths matching the textFileInputMeta's contents.
   */
  static List<String> getFiles( VariableSpace space, BaseFileInputMeta fileMeta, JavaSparkContext context )
    throws FileSystemException {
    LOG.logDebug( BaseMessages.getString( PKG, GETTING_FILES_FOR_STEP, getStepName( fileMeta ) ) );
    return getFiles( space, fileMeta, context, false );
  }

  /**
   * Returns a list of strings for the paths matching the textFileInputMeta's contents.
   */
  static List<String> getFiles( VariableSpace space, BaseFileInputMeta fileMeta, JavaSparkContext context,
                                boolean forceToIncludeSubFolder )
    throws FileSystemException {
    LOG.logDebug( BaseMessages.getString( PKG, RESOLVING_FILES, getStepName( fileMeta ), forceToIncludeSubFolder ) );

    Preconditions.checkNotNull( space );
    Preconditions.checkNotNull( fileMeta );
    Preconditions.checkNotNull( context );

    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_RESOLVERS ) );
    List<FileInputResolver> files = getFileInputResolvers( space, fileMeta, context, forceToIncludeSubFolder );
    LOG.logRowlevel( BaseMessages.getString( PKG, CREATED_RESOLVERS, files.size() ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, PROCESSING_RESOLVERS ) );
    final List<String> resultingFileList = files.stream()
      .flatMap( input -> {
        List<FileStatus> statuses = input.listStatus();
        LOG.logRowlevel( BaseMessages.getString( PKG, RESOLVER_FOUND_STATUSES, input.path, statuses.size() ) );
        return statuses.stream();
      })
      .filter( status -> {
        boolean isNotDirectory = !status.isDirectory();
        if ( !isNotDirectory ) {
          LOG.logRowlevel( BaseMessages.getString( PKG, FILTERING_DIRECTORY, status.getPath() ) );
        }
        return isNotDirectory;
      })
      .filter( status -> {
        FileInputResolver resolver = files.stream()
          .filter( r -> status.getPath().toString().contains( r.path ) )
          .findFirst()
          .orElse( files.get( 0 ) );
        boolean shouldInclude = resolver.shouldInclude( status );
        if ( !shouldInclude ) {
          LOG.logRowlevel( BaseMessages.getString( PKG, FILE_EXCLUDED, status.getPath().getName() ) );
        }
        return shouldInclude;
      })
      .map( status -> {
        FileInputResolver resolver = files.stream()
          .filter( r -> status.getPath().toString().contains( r.path ) )
          .findFirst()
          .orElse( files.get( 0 ) );
        return resolver.statusPath( status );
      })
      .collect( Collectors.toList() );

    LOG.logDebug( BaseMessages.getString( PKG, RESOLVED_FILES, resultingFileList.size(), getStepName( fileMeta ) ) );
    if ( !resultingFileList.isEmpty() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, RESOLVED_FILES_LIST, String.join( ", ", resultingFileList ) ) );
    }

    return resultingFileList;
  }

  private static String getStepName( BaseFileInputMeta fileMeta ) {
    final StepMeta parentStepMeta = fileMeta.getParentStepMeta();
    return parentStepMeta != null ? parentStepMeta.getName() : BaseMessages.getString( PKG, UNKNOWN );
  }

  /**
   * Maps the various TextFileInputMeta arrays to a resolvers
   */
  private static List<FileInputResolver> getFileInputResolvers( VariableSpace space, BaseFileInputMeta fileMeta,
                                                                JavaSparkContext fs, boolean forceToIncludeSubFolder )
    throws FileSystemException {
    LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_RESOLVERS ) );

    String[] translatedFileNames = FileUtil.translateUris( fileMeta.inputFiles.fileName, (TransMeta) space);

    LOG.logRowlevel( BaseMessages.getString( PKG, TRANSLATING_FILENAMES, translatedFileNames.length ) );

    List<FileInputResolver> resolvers = IntStream.range( 0, translatedFileNames.length )
      .mapToObj( i -> {
        String fileName = space.environmentSubstitute( translatedFileNames[ i ] );
        String fileMask = space.environmentSubstitute( fileMeta.inputFiles.fileMask[ i ] );
        String excludeMask = space.environmentSubstitute( fileMeta.inputFiles.excludeFileMask[ i ] );
        boolean required = "Y".equals( fileMeta.inputFiles.fileRequired[ i ] );
        boolean includeSubFolders = forceToIncludeSubFolder ? forceToIncludeSubFolder : fileMeta.inputFiles.includeSubFolderBoolean()[ i ];

        LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_RESOLVER_ENTRY,
          i + 1, fileName, fileMask, excludeMask, required, includeSubFolders ) );

        return new FileInputResolver( fileName, fileMask, excludeMask, required, includeSubFolders, fs );
      })
      .collect( Collectors.toList() );

    LOG.logRowlevel( BaseMessages.getString( PKG, CREATED_RESOLVERS, resolvers.size() ) );
    return resolvers;
  }

  /**
   * Returns the Uri in the form
   * scheme:schemeSpecificPart
   * e.g.
   * hdfs://namenode.example.com:8020/tmp/sales_data.csv
   * or
   * file:///home/devuser/sales_data.csv
   */
  private String statusPath( FileStatus status ) {
    final URI uri = status.getPath().toUri();
    return String
      .format( STATUS_PATH_FORMAT, uri.getScheme(), uri.getSchemeSpecificPart() );
  }

  /**
   * determines whether a given file should be included in the results. If the include or exclude regexes are defined,
   * then assumes that the entry from the meta is a directory, and child elements should be scanned. Individual files
   * which exist should be included (i.e. !refersToDir, and file exists.  non-existent file refs will result in a
   * FileNotFoundException)
   */
  private boolean shouldInclude( FileStatus status ) {
    String fileName = status.getPath().getName();

    boolean matchesInclude = ( !isNullOrEmpty( includeRegex )
      && matches( includeRegex, fileName ) );
    boolean matchesExclude = ( !isNullOrEmpty( excludeRegex )
      && matches( excludeRegex, fileName ) );

    boolean result = !refersToDir || ( matchesInclude && !matchesExclude );

    if ( refersToDir ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, EVALUATING_FILE,
        fileName, matchesInclude, matchesExclude, result ) );
    }

    return result;
  }

  private List<FileStatus> listStatus() {
    LOG.logRowlevel( BaseMessages.getString( PKG, LISTING_STATUS, uri.getPath() ) );

    try {
      FileSystem fileSystem = fileSystemSupplier.get();
      LOG.logRowlevel( BaseMessages.getString( PKG, FILESYSTEM_OBTAINED ) );

      final List<FileStatus> fileStatuses = Arrays.asList( fileSystem.listStatus(
        new Path( uri.getPath() ) ) );
      LOG.logRowlevel( BaseMessages.getString( PKG, FOUND_STATUS_ENTRIES, fileStatuses.size(), uri.getPath() ) );

      List<FileStatus> children = emptyList();
      if ( subdirs ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, SCANNING_SUBDIRS ) );
        children = fileStatuses.stream()
          .filter( FileStatus::isDirectory )
          .flatMap( file -> {
            LOG.logRowlevel( BaseMessages.getString( PKG, SCANNING_SUBDIR, file.getPath() ) );
            return recurseDirs( fileSystem, file ).stream();
          })
          .collect( Collectors.toList() );
        LOG.logRowlevel( BaseMessages.getString( PKG, FOUND_FILES_IN_SUBDIRS, children.size() ) );
      }

      int totalCount = fileStatuses.size() + children.size();
      LOG.logRowlevel( BaseMessages.getString( PKG, TOTAL_STATUS_ENTRIES, totalCount ) );

      return ImmutableList.<FileStatus>builder()
        .addAll( fileStatuses )
        .addAll( children )
        .build();
    } catch ( FileNotFoundException fnf ) {
      if ( required ) {
        LOG.logError( BaseMessages.getString( PKG, REQUIRED_FILE_NOT_FOUND, uri.getPath() ) );
        throw new SparkEngineException( BaseMessages.getString( PKG, REQUIRED_FILE_NOT_FOUND, uri.getPath() ), fnf );
      }
      // if not required, we can ignore.
      LOG.logRowlevel( BaseMessages.getString( PKG, FILE_NOT_FOUND_NOT_REQUIRED, uri.getPath() ) );
      return emptyList();
    } catch ( IOException e ) {
      LOG.logError( BaseMessages.getString( PKG, FAILED_GET_STATUS, uri.getPath() ), e );
      throw new SparkEngineException( e );
    }
  }

  private List<FileStatus> recurseDirs( FileSystem fileSystem, FileStatus file ) {
    if ( file.isFile() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, FOUND_FILE, file.getPath() ) );
      return singletonList( file );
    }
    try {
      LOG.logRowlevel( BaseMessages.getString( PKG, RECURSING_DIRECTORY, file.getPath() ) );
      List<FileStatus> results = Arrays.stream( fileSystem.listStatus( file.getPath() ) )
        .flatMap( dir -> recurseDirs( fileSystem, dir ).stream() )
        .collect( Collectors.toList() );
      LOG.logRowlevel( BaseMessages.getString( PKG, FOUND_FILES_IN_DIR, results.size(), file.getPath() ) );
      return results;
    } catch ( IOException e ) {
      LOG.logError( BaseMessages.getString( PKG, ERROR_RECURSING_DIR, file.getPath() ), e );
      throw new SparkEngineException( e );
    }
  }
}

