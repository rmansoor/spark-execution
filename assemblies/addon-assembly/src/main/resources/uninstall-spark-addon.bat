@REM uninstall-spark-addon.bat
@ECHO off
setlocal enabledelayedexpansion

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

SET CURRENTFOLDER=%~dp0
md %CURRENTFOLDER%\.uninstalled 2>NUL
set UNINSTALLEDFOLDER=%CURRENTFOLDER%\.uninstalled

md %UNINSTALLEDFOLDER%\plugins 2>NUL
md %UNINSTALLEDFOLDER%\lib 2>NUL

ECHO Spark Execution Addon Uninstaller
ECHO ===================================
ECHO.

REM Function to remove a single file or directory
REM Usage: call :remove_item "source_path" "destination_path" "description"
goto :main

:remove_item
set "source=%~1"
set "destination=%~2"
set "description=%~3"

if exist "%source%" (
    move "%source%" "%destination%" >NUL 2>&1
    if !ERRORLEVEL! EQU 0 (
        ECHO [REMOVED] %description%
    ) else (
        ECHO [WARNING] Failed to remove %description%
    )
) else (
    ECHO [SKIPPED] %description% not found
)
goto :eof

:main
REM Remove plugin directory
call :remove_item "%CURRENTFOLDER%\plugins\spark-execution-plugin" "%UNINSTALLEDFOLDER%\plugins\spark-execution-plugin" "Plugin directory: plugins\spark-execution-plugin"

REM Remove daemon directory
call :remove_item "%CURRENTFOLDER%\spark-execution-daemon" "%UNINSTALLEDFOLDER%\spark-execution-daemon" "Daemon directory: spark-execution-daemon"

REM Remove WebSocket libraries using wildcard pattern
REM Function to remove JAR files matching a pattern
REM Usage: call :remove_jar_pattern "pattern" "library_type"
goto :remove_jars

:remove_jar_pattern
set "pattern=%~1"
set "library_type=%~2"
set "found=false"

for %%f in ("%pattern%") do (
    if exist "%%f" (
        set "found=true"
        move "%%f" "%UNINSTALLEDFOLDER%\lib\" >NUL 2>&1
        if !ERRORLEVEL! EQU 0 (
            ECHO [REMOVED] %library_type%: %%~nxf
        ) else (
            ECHO [WARNING] Failed to remove %library_type%: %%~nxf
        )
    )
)
if "!found!"=="false" (
    ECHO [SKIPPED] No %library_type% files found in lib\
)
goto :eof

:remove_jars
call :remove_jar_pattern "%CURRENTFOLDER%\lib\tyrus-standalone-client-*.jar" "WebSocket library"

REM Remove application files
call :remove_item "%CURRENTFOLDER%\spark-app-builder.bat" "%UNINSTALLEDFOLDER%\spark-app-builder.bat" "Application file: spark-app-builder.bat"
call :remove_item "%CURRENTFOLDER%\spark-app-builder.sh" "%UNINSTALLEDFOLDER%\spark-app-builder.sh" "Application file: spark-app-builder.sh"
call :remove_item "%CURRENTFOLDER%\README-spark-app-builder.txt" "%UNINSTALLEDFOLDER%\README-spark-app-builder.txt" "Documentation file: README-spark-app-builder.txt"
call :remove_item "%CURRENTFOLDER%\pdi-spark-driver.zip" "%UNINSTALLEDFOLDER%\pdi-spark-driver.zip" "Driver archive: pdi-spark-driver.zip"

ECHO.
ECHO Uninstallation completed. Removed files have been moved to: .uninstalled\
ECHO To completely remove the addon, delete the .uninstalled folder.
