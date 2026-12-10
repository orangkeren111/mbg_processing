# MBG Processing (Arsitektur Lambda)

Batch layer = Hadoop Streaming (MapReduce), speed layer = Spark Structured Streaming,
serving layer = MongoDB Atlas, presentasi = Express + React. Semua pemrosesan di WSL,
dashboard di Windows. Orkestrasi memakai **Apache Oozie** (5 shell-action berurutan).

## Setup

```bash
# Di WSL, dari folder repo (mis. ~/mbg_processing)
python3 -m venv .venv && source .venv/bin/activate
pip install -r pipeline/requirements.txt
cp pipeline/.env.example pipeline/.env      # isi MONGO_URI (jangan di-commit)
```

Data (sudah ada di repo lokal, tidak di-commit kecuali pemetaan & GeoJSON):
- `data/raw/mbg.csv` (Kaggle, 13.000 baris x 26 kolom)
- `data/raw/provinces.geojson` dan salinan `presentation/client/public/indonesia-provinces.geojson`
- `data/raw/province_mapping.csv` (38 baris: `kaggle_name,geojson_name,province_code`) — periksa manual

Dashboard (Windows):
```bash
cd presentation/server && npm install && cp .env.example .env   # isi MONGO_URI
cd ../client && npm install
```

## Menjalankan pipeline manual (untuk debugging per tahap)

```bash
source .venv/bin/activate
spark-submit pipeline/etl_job.py                  # 1. ETL + PCA
python3 pipeline/split_batch_stream.py            # 2. split 10k batch / 3k stream
hdfs dfs -rm -r -f /batch/output
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming.jar \
  -files pipeline/mapper.py,pipeline/reducer.py \
  -mapper "python3 mapper.py" -reducer "python3 reducer.py" \
  -D mapreduce.job.reduces=2 \
  -input '/batch/part-*.csv' -output /batch/output   # 3. batch layer
spark-submit pipeline/load_batch_to_atlas.py      # 4. batch -> Atlas
DEMO_MODE=1 spark-submit pipeline/streaming_job.py   # 5. speed layer (15 dtk/berkas, berhenti otomatis)
```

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
