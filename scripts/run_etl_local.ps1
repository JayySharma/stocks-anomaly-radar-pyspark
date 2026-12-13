# Local Windows runner for the Spark ETL.
# CI (ubuntu) needs none of this; see .github/workflows/spark_etl_pipeline.yml.
#
# Requires (one-time setup, already done on this machine):
#   - Portable Temurin JDK 17 in $HOME\.jdks\jdk-17*
#   - winutils.exe + hadoop.dll in $HOME\.hadoop\bin (Hadoop needs them on Windows)
#   - .venv created from requirements-etl.txt

$ErrorActionPreference = "Stop"
$repo = Split-Path $PSScriptRoot -Parent

$jdk = Get-ChildItem "$HOME\.jdks" -Directory -Filter "jdk-17*" | Select-Object -First 1
if (-not $jdk) { throw "No JDK 17 found under $HOME\.jdks (PySpark 4.x needs Java 17+)." }
if (-not (Test-Path "$HOME\.hadoop\bin\winutils.exe")) {
    throw "winutils.exe missing from $HOME\.hadoop\bin (required for local Parquet writes)."
}

$env:JAVA_HOME = $jdk.FullName
$env:HADOOP_HOME = "$HOME\.hadoop"
$env:PATH = "$env:JAVA_HOME\bin;$env:HADOOP_HOME\bin;$env:PATH"

& "$repo\.venv\Scripts\python.exe" "$repo\src\spark_processor.py"
exit $LASTEXITCODE
