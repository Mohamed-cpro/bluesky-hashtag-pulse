@echo off
REM Run the Bluesky Hashtag Pulse Spark job (Windows CMD / PowerShell).
REM Usage:  spark\run_spark.bat          normal run (resumes from the checkpoint)
REM         spark\run_spark.bat clean    delete the checkpoint first

cd /d "%~dp0.."

if /i "%1"=="clean" (
  echo Removing checkpoints...
  if exist checkpoints rmdir /s /q checkpoints
)

echo Starting Spark Structured Streaming (Ctrl+C to stop)...
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10 spark\bluesky_spark.py
