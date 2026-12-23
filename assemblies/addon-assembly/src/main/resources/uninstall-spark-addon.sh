#!/bin/sh

# CROSSWALK DATA PROPRIETARY AND CONFIDENTIAL
#
# Copyright 2024 Crosswalk Data. All rights reserved.
#
# NOTICE: All information including source code contained herein is, and
# remains the sole property of Crosswalk Data and its licensors. The intellectual
# and technical concepts contained herein are proprietary and confidential
# to, and are trade secrets of Crosswalk Data and may be covered by U.S. and foreign
# patents, or patents in process, and are protected by trade secret and
# copyright laws. The receipt or possession of this source code and/or related
# information does not convey or imply any rights to reproduce, disclose or
# distribute its contents, or to manufacture, use, or sell anything that it
# may describe, in whole or in part. Any reproduction, modification, distribution,
# or public display of this information without the express written authorization
# from Crosswalk Data is strictly prohibited and in violation of applicable laws and
# international treaties. Access to the source code contained herein is strictly
# prohibited to anyone except those individuals and entities who have executed
# confidentiality and non-disclosure agreements or other agreements with Crosswalk Data,
# explicitly covering such access.

mkdir -p -- "$PWD/.uninstalled"
INSTALLEDDIR=$PWD/.uninstalled

mkdir -p -- $INSTALLEDDIR/plugins
mkdir -p -- $INSTALLEDDIR/lib

echo "Spark Execution Addon Uninstaller"
echo "=================================="
echo

# Function to remove individual items (files/directories)
remove_item() {
    local source="$1"
    local destination="$2"
    local description="$3"
    
    if [ -e "$source" ]; then
        if mv "$source" "$destination" 2>/dev/null; then
            echo "[REMOVED] $description"
        else
            echo "[WARNING] Failed to remove $description"
        fi
    else
        echo "[SKIPPED] $(echo "$description" | sed 's/^[^:]*: //')not found: $(basename "$source")"
    fi
}

# Function to remove JAR files matching a pattern
remove_jar_pattern() {
    local pattern="$1"
    local destination="$2"
    local description="$3"
    
    FOUND=false
    for jar in $pattern; do
        if [ -e "$jar" ]; then
            FOUND=true
            filename=$(basename "$jar")
            if mv "$jar" "$destination" 2>/dev/null; then
                echo "[REMOVED] $description: $filename"
            else
                echo "[WARNING] Failed to remove $description: $filename"
            fi
        fi
    done
    
    if [ "$FOUND" = false ]; then
        pattern_name=$(basename "$pattern" | sed 's/\*/.../g')
        echo "[SKIPPED] No $pattern_name files found in $(dirname "$pattern" | sed 's|.*/||')/"
    fi
}

# Remove directories
remove_item "$PWD/plugins/spark-execution-plugin" "$INSTALLEDDIR/plugins/spark-execution-plugin" "Plugin directory: plugins/spark-execution-plugin"
remove_item "$PWD/spark-execution-daemon" "$INSTALLEDDIR/spark-execution-daemon" "Daemon directory: spark-execution-daemon"

# Remove WebSocket libraries
remove_jar_pattern "$PWD/lib/tyrus-standalone-client-*.jar" "$INSTALLEDDIR/lib/" "WebSocket library"

# Remove application files
remove_item "$PWD/spark-app-builder.bat" "$INSTALLEDDIR/" "Application file: spark-app-builder.bat"
remove_item "$PWD/spark-app-builder.sh" "$INSTALLEDDIR/" "Application file: spark-app-builder.sh"
remove_item "$PWD/README-spark-app-builder.txt" "$INSTALLEDDIR/" "Documentation file: README-spark-app-builder.txt"
remove_item "$PWD/pdi-spark-driver.zip" "$INSTALLEDDIR/" "Driver archive: pdi-spark-driver.zip"

echo
echo "Uninstallation completed. Removed files have been moved to: .uninstalled/"
echo "To completely remove the addon, delete the .uninstalled folder."
