@REM spark-app-builder.bat
@ECHO off

REM CROSSWALK DATA PROPRIETARY AND CONFIDENTIAL
REM
REM Copyright 2024 Crosswalk Data. All rights reserved.
REM
REM NOTICE: All information including source code contained herein is, and
REM remains the sole property of Crosswalk Data and its licensors. The intellectual
REM and technical concepts contained herein are proprietary and confidential
REM to, and are trade secrets of Crosswalk Data and may be covered by U.S. and foreign
REM patents, or patents in process, and are protected by trade secret and
REM copyright laws. The receipt or possession of this source code and/or related
REM information does not convey or imply any rights to reproduce, disclose or
REM distribute its contents, or to manufacture, use, or sell anything that it
REM may describe, in whole or in part. Any reproduction, modification, distribution,
REM or public display of this information without the express written authorization
REM from Crosswalk Data is strictly prohibited and in violation of applicable laws and
REM international treaties. Access to the source code contained herein is strictly
REM prohibited to anyone except those individuals and entities who have executed
REM confidentiality and non-disclosure agreements or other agreements with Crosswalk Data,
REM explicitly covering such access.

setlocal
SET initialDir=%cd%
pushd %~dp0
SET SPOON_CONSOLE=1
set LIBSPATH=plugins/spark-execution-plugin

if "%PENTAHO_DI_JAVA_OPTIONS%"=="" set "PENTAHO_DI_JAVA_OPTIONS=-Xms1024m -Xmx3072m"

call Spoon.bat -lib ..\%LIBSPATH% -main com.pentaho.di.engine.spark.driver.app.builder.SparkDriverAppBuilder %*
popd
