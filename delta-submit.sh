#!/bin/sh
# Use the installed Spark 4.1 distribution and pinned Delta Spark connector.
set -eu
exec "${RETAIL_SPARK_SUBMIT:-spark-submit}" --master 'local[2]' --driver-memory 1g \
  --packages io.delta:delta-spark_4.1_2.13:4.1.0 \
  --repositories https://repo.maven.apache.org/maven2 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=4 "$@"
