#!/bin/bash
# Helper script to submit PySpark jobs to the Spark master
# Usage: ./submit_job.sh <script_name.py> [args...]

SCRIPT_NAME=$1
shift

docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --driver-memory 1g \
  --executor-memory 1g \
  /spark_jobs/"$SCRIPT_NAME" "$@"
