#!/usr/bin/env bash
# Menyalakan / mematikan / mengecek layanan lokal di WSL: mongod, HDFS, YARN.
# Idempoten: aman dijalankan berulang kali.
#   scripts/start_all.sh start|stop|status
set -u

export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-11-openjdk-amd64}"
export HADOOP_HOME="${HADOOP_HOME:-/usr/local/hadoop}"
export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-$HADOOP_HOME/etc/hadoop}"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$SPARK_HOME/bin:$PATH"

MONGO_PORT="${MONGO_PORT:-27018}"
MONGO_DBPATH="${MONGO_DBPATH:-$HOME/mongodb/data}"
MONGO_LOG="${MONGO_LOG:-$HOME/mongodb/mongod.log}"

is_java_running() { jps 2>/dev/null | grep -qw "$1"; }

start_hdfs_yarn_daemon() {  # $1 = hdfs|yarn, $2 = nama daemon, $3 = nama kelas di jps
  if is_java_running "$3"; then
    echo "[skip] $3 sudah berjalan"
  else
    echo "[start] $3"
    "$1" --daemon start "$2"
  fi
}

start_all() {
  mkdir -p "$MONGO_DBPATH" "$(dirname "$MONGO_LOG")"
  if pgrep -f "mongod.*--port $MONGO_PORT" >/dev/null; then
    echo "[skip] mongod sudah berjalan di port $MONGO_PORT"
  else
    echo "[start] mongod (port $MONGO_PORT)"
    mongod --dbpath "$MONGO_DBPATH" --port "$MONGO_PORT" --bind_ip 127.0.0.1 \
      --fork --logpath "$MONGO_LOG" --logappend >/dev/null || echo "[warn] mongod gagal start, cek $MONGO_LOG"
  fi

  start_hdfs_yarn_daemon hdfs namenode NameNode
  start_hdfs_yarn_daemon hdfs datanode DataNode
  start_hdfs_yarn_daemon yarn resourcemanager ResourceManager
  start_hdfs_yarn_daemon yarn nodemanager NodeManager

  echo "[wait] HDFS keluar dari safe mode..."
  hdfs dfsadmin -safemode wait
  status
}

stop_all() {
  yarn --daemon stop nodemanager
  yarn --daemon stop resourcemanager
  hdfs --daemon stop datanode
  hdfs --daemon stop namenode
  pkill -f "mongod.*--port $MONGO_PORT" && echo "[stop] mongod" || echo "[skip] mongod tidak berjalan"
  status
}

status() {
  echo "--- jps ---"
  jps | grep -v Jps
  echo "--- mongod port $MONGO_PORT ---"
  if ss -ltn 2>/dev/null | grep -q ":$MONGO_PORT "; then
    echo "LISTEN 127.0.0.1:$MONGO_PORT"
  else
    echo "tidak mendengarkan"
  fi
}

case "${1:-}" in
  start) start_all ;;
  stop) stop_all ;;
  status) status ;;
  *) echo "Pemakaian: $0 start|stop|status"; exit 1 ;;
esac
