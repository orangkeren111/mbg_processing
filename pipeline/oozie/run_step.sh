#!/bin/bash
# Dijalankan oleh Oozie shell-action: bash run_step.sh <langkah>
# Semua langkah dijalankan dari folder repo di WSL (REPO_DIR) karena data mentah,
# replay_staging/, stream_input/ dan pipeline/.env berada di filesystem lokal.
set -euo pipefail

STEP="${1:?langkah: etl|split|batch|load|stream}"
: "${REPO_DIR:?REPO_DIR belum diset (lihat job.properties)}"

# Variabel lingkungan dari job.properties (kosong -> abaikan agar .env tetap terbaca)
for v in JAVA_HOME HADOOP_HOME SPARK_HOME PYSPARK_PYTHON MONGO_URI; do
  if [ -z "${!v:-}" ]; then unset "$v"; fi
done
export PATH="${SPARK_HOME:-/opt/spark}/bin:${HADOOP_HOME:-/opt/hadoop}/bin:$PATH"
export HADOOP_HOME="${HADOOP_HOME:-/opt/hadoop}"
export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-$HADOOP_HOME/etc/hadoop}"
PY="${PYSPARK_PYTHON:-python3}"
export PYSPARK_PYTHON="$PY"

cd "$REPO_DIR"
echo "[run_step] step=$STEP repo=$REPO_DIR"

case "$STEP" in
  etl)    spark-submit pipeline/etl_job.py ;;
  split)  "$PY" pipeline/split_batch_stream.py ;;
  batch)
    hdfs dfs -rm -r -f -skipTrash /batch/output
    STREAMING_JAR=$(ls "$HADOOP_HOME"/share/hadoop/tools/lib/hadoop-streaming-*.jar | head -n1)
    hadoop jar "$STREAMING_JAR" \
      -D mapreduce.job.reduces=2 \
      -files pipeline/mapper.py,pipeline/reducer.py \
      -mapper "$PY mapper.py" \
      -reducer "$PY reducer.py" \
      -input '/batch/part-*.csv' \
      -output /batch/output ;;
  load)   spark-submit pipeline/load_batch_to_atlas.py ;;
  stream) STREAM_EXIT_WHEN_DONE=1 spark-submit pipeline/streaming_job.py ;;
  *) echo "langkah tidak dikenal: $STEP" >&2; exit 2 ;;
esac
