#!/usr/bin/env bash
# Menjalankan seluruh pipeline dengan data yang sengaja dirusak (fault injection),
# TERISOLASI dari data utama: HDFS di /fault, MongoDB database mbg_fault, folder lokal /tmp/mbg_fault.
# Jalankan di WSL dari folder repo:  scripts/run_fault_demo.sh
set -euo pipefail
cd "$(dirname "$0")/.."
REPO="$PWD"
"$REPO/scripts/start_all.sh" start >/dev/null

PY="${PYSPARK_PYTHON:-$HOME/mbg-venv/bin/python3}"
export PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY"
export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-11-openjdk-amd64}" HADOOP_HOME="${HADOOP_HOME:-/usr/local/hadoop}"
export HADOOP_CONF_DIR="$HADOOP_HOME/etc/hadoop" SPARK_HOME="${SPARK_HOME:-$HOME/spark}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$SPARK_HOME/bin:$PATH"

W=/tmp/mbg_fault; rm -rf "$W"; mkdir -p "$W"
export MONGO_URI="${FAULT_MONGO_URI:-mongodb://127.0.0.1:27018/}" MONGO_DB=mbg_fault HDFS_BASE=/fault
export FAULTY_CSV="$W/mbg_faulty.csv" RAW_DATA_PATH="file://$W/mbg_faulty.csv"
export REPLAY_STAGING_DIR="$W/replay" STREAM_INPUT_DIR="$W/stream_input" BAD_FILES_DIR="$W/bad_files" TMP_BATCH_DIR="$W/batch_tmp"
export CHECKPOINT_PATH="file://$W/ckpt" DEMO_MODE=1 STREAM_EXIT_WHEN_DONE=1

hdfs dfs -rm -r -f -skipTrash /fault >/dev/null 2>&1 || true
echo "== 1. inject data"; "$PY" scripts/inject_faults.py data
echo "== 2. ETL";         spark-submit pipeline/etl_job.py 2>&1 | grep -E "Traceback|Error" || true
echo "== 3. split";       "$PY" pipeline/split_batch_stream.py
echo "== 4. inject stream"; "$PY" scripts/inject_faults.py stream
echo "== 5. batch (Hadoop Streaming)"
STREAMING_JAR=$(ls "$HADOOP_HOME"/share/hadoop/tools/lib/hadoop-streaming-*.jar | head -n1)
hadoop jar "$STREAMING_JAR" -D mapreduce.job.reduces=2 -files pipeline/mapper.py,pipeline/reducer.py \
  -mapper "$PY mapper.py" -reducer "$PY reducer.py" -input '/fault/batch/part-*.csv' -output /fault/batch/output 2>&1 | tail -3
echo "== 6. load batch";  spark-submit pipeline/load_batch_to_atlas.py 2>&1 | grep -E "Traceback|Error" || true
echo "== 7. streaming";   spark-submit pipeline/streaming_job.py 2>&1 | grep -E "feeder|Traceback|Error" || true
echo "== selesai. Data di database mbg_fault; berkas rusak: $BAD_FILES_DIR"; ls "$BAD_FILES_DIR"
