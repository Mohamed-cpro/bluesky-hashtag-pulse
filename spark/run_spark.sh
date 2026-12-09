#!/usr/bin/env bash
# Run the Bluesky Hashtag Pulse Spark job.
# Usage (from anywhere):
#   bash spark/run_spark.sh          # normal run (resumes from the checkpoint)
#   bash spark/run_spark.sh clean    # delete the checkpoint first (fresh start)
set -e

# Go to the project root (the folder above "spark/")
cd "$(dirname "$0")/.."

# Must match your Spark and Scala versions (Spark 3.5.10, Scala 2.12)
PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10"

if [ "$1" = "clean" ]; then
  echo "Removing checkpoints/ ..."
  rm -rf checkpoints
fi

echo "Starting Spark Structured Streaming (Ctrl+C to stop)..."
spark-submit --packages "$PACKAGES" spark/bluesky_spark.py
