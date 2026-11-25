#!/usr/bin/env bash
# Run one pipeline step on the standalone Spark cluster and keep its full output and timing.
# Usage: ~/scotus/run_step.sh check_raw|labels|vote_table|utterances|modeling_table
set -uo pipefail
STEP="$1"
BUCKET=dsan6000-supreme-court-sv642
SPARK_HOME=~/spark-4.3.0-bin-hadoop3
MASTER_IP=$(hostname -I | awk '{print $1}')
LOG=~/scotus/logs/$STEP.txt
OUT_ARGS="--out-root s3a://$BUCKET/processed"; [ "$STEP" = "check_raw" ] && OUT_ARGS=""
start=$(date +%s)
echo "== $STEP started $(date -u '+%Y-%m-%d %H:%M:%S UTC') on spark://$MASTER_IP:7077" | tee "$LOG"
$SPARK_HOME/bin/spark-submit \
  --master "spark://$MASTER_IP:7077" \
  --packages org.apache.hadoop:hadoop-aws:3.5.0 \
  --driver-memory 4g --executor-memory 5g --executor-cores 2 \
  --conf spark.pyspark.driver.python=$HOME/scotus/.venv/bin/python \
  --conf spark.pyspark.python=python3 \
  --conf spark.sql.shuffle.partitions=24 \
  --conf spark.eventLog.enabled=true --conf spark.eventLog.dir=file://$HOME/scotus/spark-events \
  --conf spark.app.name="scotus-$STEP" \
  --py-files ~/scotus/code/pipeline.zip \
  ~/scotus/code/$STEP.py --data-root "s3a://$BUCKET/raw" $OUT_ARGS >> "$LOG" 2>&1
status=$?
echo "== $STEP finished with exit $status in $(( $(date +%s) - start ))s" | tee -a "$LOG"
exit $status
