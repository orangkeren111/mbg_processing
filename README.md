# MBG Processing (Arsitektur Lambda)

Batch layer = Hadoop Streaming (MapReduce), speed layer = Spark Structured Streaming,
serving layer = MongoDB Atlas, presentasi = Express + React. Semua pemrosesan di WSL,
dashboard di Windows. Orkestrasi memakai **Apache Oozie** (5 shell-action berurutan).

## Setup

```bash
# Di WSL, dari folder repo (mis. ~/mbg_processing)
# Pakai Python 3.12 (atau 3.10/3.11): PySpark 3.5 tidak cocok dengan Python 3.14
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r pipeline/requirements.txt
cp pipeline/.env.example pipeline/.env      # isi MONGO_URI (jangan di-commit)

# Environment Hadoop/Spark (sesuaikan path; letakkan di ~/.bashrc)
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export HADOOP_HOME=/usr/local/hadoop
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop   # wajib: agar Spark membaca fs.defaultFS (HDFS)
export SPARK_HOME=$HOME/spark
export PATH=$JAVA_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$SPARK_HOME/bin:$PATH
```

HDFS harus hidup di sesi yang sama dengan pipeline (`start-dfs.sh`, atau
`hdfs --daemon start namenode && hdfs --daemon start datanode`). Di WSL, proses
latar mati ketika semua sesi `wsl` ditutup, jadi nyalakan ulang bila perlu dan cek dengan `jps`.

Data (sudah ada di repo lokal, tidak di-commit kecuali pemetaan & GeoJSON):
- `data/raw/mbg.csv` (Kaggle, 13.000 baris x 26 kolom)
- `data/raw/provinces.geojson` dan salinan `presentation/client/public/indonesia-provinces.geojson`
- `data/raw/province_mapping.csv` (38 baris: `kaggle_name,geojson_name,province_code`) — periksa manual

Dashboard (Windows):
```bash
cd presentation/server && npm install && cp .env.example .env   # isi MONGO_URI
cd ../client && npm install
```

## Menyalakan layanan WSL (mongod, HDFS, YARN)

```bash
scripts/start_all.sh start    # idempoten: hanya menyalakan yang belum jalan, menunggu HDFS keluar safe mode
scripts/start_all.sh status   # jps + port mongod 27018
scripts/start_all.sh stop
```

Skrip memakai default `HADOOP_HOME=/usr/local/hadoop`, `JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64`,
`SPARK_HOME=~/spark` (bisa di-override lewat environment). mongod memakai port 27018, dbpath `~/mongodb/data`.

Semua proses WSL mati begitu semua sesi `wsl` ditutup. Biarkan satu terminal WSL tetap terbuka, atau jalankan dari PowerShell:

```powershell
wsl -- bash -lc "cd /mnt/d/GitHub/mbg_processing && scripts/start_all.sh start && sleep infinity"
```

## Menjalankan pipeline manual (untuk debugging per tahap)

```bash
source .venv/bin/activate
spark-submit pipeline/etl_job.py                  # 1. ETL + PCA
python3 pipeline/split_batch_stream.py            # 2. split 10k batch / 3k stream
hdfs dfs -rm -r -f /batch/output
STREAMING_JAR=$(ls "$HADOOP_HOME"/share/hadoop/tools/lib/hadoop-streaming-*.jar | head -n1)
hadoop jar "$STREAMING_JAR" \
  -D mapreduce.job.reduces=2 \
  -files pipeline/mapper.py,pipeline/reducer.py \
  -mapper "python3 mapper.py" -reducer "python3 reducer.py" \
  -input '/batch/part-*.csv' -output /batch/output   # 3. batch layer
spark-submit pipeline/load_batch_to_atlas.py      # 4. batch -> Atlas
DEMO_MODE=1 spark-submit pipeline/streaming_job.py   # 5. speed layer (15 dtk/berkas, berhenti otomatis)
```

## Menjalankan tes

Tes tidak membutuhkan Spark, HDFS, atau MongoDB (pyspark/pymongo diimpor lazy di `streaming_job.py`).

```bash
# Di WSL (venv yang sama dengan pipeline)
source .venv/bin/activate
pip install -r pipeline/requirements-dev.txt
cd pipeline && python -m pytest -q tests        # mapper/reducer, streaming (validate, merge_summary), split

# Server dashboard (logika gabungan batch+stream)
cd presentation/server && npm test
```

Untuk menguji `streaming_job.py` tanpa menyentuh data `mbg`: set `MONGO_DB=mbg_test`,
`REPLAY_STAGING_DIR`, `STREAM_INPUT_DIR`, `BAD_FILES_DIR`, dan `CHECKPOINT_PATH=file:///tmp/ckpt`.

## Menjalankan lewat Oozie

1. Edit `pipeline/oozie/job.properties`: `REPO_DIR` (path Linux repo di WSL), `PYSPARK_PYTHON` (python venv).
2. Upload workflow dan jalankan:
```bash
hdfs dfs -mkdir -p /user/$USER/oozie/mbg
hdfs dfs -put -f pipeline/oozie/workflow.xml pipeline/oozie/run_step.sh /user/$USER/oozie/mbg/
oozie job -oozie http://localhost:11000/oozie -config pipeline/oozie/job.properties -run
```
Semua skrip dijalankan dari `REPO_DIR` (data lokal dan `pipeline/.env` dibaca dari sana),
jadi tidak perlu meng-upload skrip Python ke HDFS. `MONGO_URI` dibiarkan kosong di
`job.properties` agar dibaca dari `pipeline/.env`.

## Fault injection (Bab 7)

```bash
python3 scripts/inject_faults.py data     # membuat data/raw/mbg_faulty.csv (null, duplikat, jarak tidak wajar)
RAW_DATA_PATH=file://$PWD/data/raw/mbg_faulty.csv spark-submit pipeline/etl_job.py
python3 pipeline/split_batch_stream.py
python3 scripts/inject_faults.py stream   # berkas schema drift + late arrival ke replay_staging/
DEMO_MODE=1 spark-submit pipeline/streaming_job.py
```
Hasil: cek `data_quality_log`, `invalid_records`, folder `bad_files/`, dan `stream_province_summary`.

## Dashboard

```bash
# Terminal 1: API (http://localhost:3000)
cd presentation/server && npm start
# Terminal 2: UI (http://localhost:5173)
cd presentation/client && npm run dev
```
