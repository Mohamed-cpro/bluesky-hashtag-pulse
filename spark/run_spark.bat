@echo off
cd /d "%~dp0.."

if /i "%1"=="clean" (
    echo Removing Spark checkpoints...
    if exist "checkpoint_backup\bluesky" (
        rmdir /s /q "checkpoint_backup\bluesky"
    )
)

echo Starting Spark Structured Streaming...
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10 spark\bluesky_spark.py