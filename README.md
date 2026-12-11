# MBG Processing (Arsitektur Lambda)

Batch layer = Hadoop Streaming (MapReduce), speed layer = Spark Structured Streaming,
serving layer = MongoDB Atlas, presentasi = Express + React. Semua pemrosesan di WSL,
dashboard di Windows. Orkestrasi memakai **Luigi** (5 task berurutan, `pipeline/luigi_pipeline.py`). Oozie ditinggalkan
karena build Oozie 5.2.1 gagal untuk Hadoop 3 (lihat `docs/changelog.md`).

## Setup

```bash
# Di WSL, dari folder repo (path bebas: ~/mbg_processing atau /mnt/<drive>/...)
# Pakai Python 3.12 (atau 3.10/3.11): PySpark 3.5 tidak cocok dengan Python 3.14
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r pipeline/requirements.txt
cp pipeline/.env.example pipeline/.env      # isi MONGO_URI (jangan di-commit)

# Environment Hadoop/Spark (path ini contoh; sesuaikan dengan laptopmu dan letakkan di ~/.bashrc)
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

## Menjalankan lewat Luigi (orkestrasi)

`pipeline/luigi_pipeline.py` menjalankan 5 tahap yang sama dengan langkah manual di atas:

```
EtlTask -> SplitTask -> BatchMapReduceTask -> LoadBatchTask -> StreamingTask -> MbgPipeline
```

Setiap task yang sukses menulis penanda `luigi_markers/<run-id>/<tahap>.done` (berisi waktu selesai,
durasi, dan path log). Log tiap tahap ada di `logs/luigi/<run-id>_<tahap>.log`. Keduanya tidak di-commit.

```bash
# Di WSL, dari folder repo, venv aktif, layanan (scripts/start_all.sh) sudah jalan
pip install -r pipeline/requirements.txt          # termasuk luigi
python pipeline/luigi_pipeline.py                  # run-id default = tanggal hari ini
python pipeline/luigi_pipeline.py --run-id demo-2  # run-id baru = jalankan semua dari awal
```

- **Rerun aman:** perintah yang sama dengan run-id yang sama melewati task yang sudah selesai. Jika satu
  tahap gagal, perbaiki lalu jalankan ulang perintah yang sama: Luigi melanjutkan dari tahap yang gagal.
- **Ulang satu tahap:** hapus penandanya, misal `rm luigi_markers/<run-id>/5_streaming.done`, lalu jalankan
  ulang. (StreamingTask otomatis membuat ulang berkas replay bila `replay_staging/` sudah kosong.)
- **Mulai dari nol:** `--fresh` menghapus penanda run-id itu lebih dulu sehingga semua tahap jalan ulang
  (`python pipeline/luigi_pipeline.py --run-id demo-2 --fresh`). Bila penanda ada tetapi `/clean/cleaned.csv`
  sudah tidak ada di HDFS (data dibersihkan), skrip mencetak peringatan agar memakai `--fresh` atau run-id baru.
- **Run terisolasi (tidak menyentuh data `mbg`):** set `MONGO_DB=mbg_uji HDFS_BASE=/uji` (opsional
  `REPLAY_STAGING_DIR`, `STREAM_INPUT_DIR`, `BAD_FILES_DIR`, `TMP_BATCH_DIR`, `CHECKPOINT_PATH`,
  `LUIGI_MARKER_DIR`, `LUIGI_LOG_DIR`) sebelum menjalankan perintah di atas. Default tanpa variabel ini tidak berubah.
- **Opsi:** `DEMO_MODE` streaming aktif secara default (15 dtk/berkas). `JAVA_HOME`, `HADOOP_HOME`, `SPARK_HOME`
  diambil dari environment; bila kosong dipakai default `/usr/lib/jvm/java-11-openjdk-amd64`, `/usr/local/hadoop`, dan folder pip pyspark.

### Contoh lingkungan (path berbeda per laptop, sesuaikan)

| | Laptop jenny | Laptop teman |
|---|---|---|
| Repo | `/mnt/d/GitHub/mbg_processing` | `/mnt/c/Kuliah/BigData/Project/mbg_processing` |
| Hadoop | 3.4.1, `HADOOP_HOME=/usr/local/hadoop` | 3.4.3, `/usr/local/hadoop` |
| Spark | `SPARK_HOME=~/spark` (ada juga pyspark pip 3.5.10) | PySpark dari pip, `SPARK_HOME` = folder paket |
| Python | venv `~/mbg-venv` | venv `~/.venvs/mbg` |
| MongoDB | mongod lokal `:27018` (atau Atlas lewat `MONGO_URI`) | mongod lokal `:27018` |

Contoh di laptop jenny:
```bash
source ~/mbg-venv/bin/activate && pip install -r pipeline/requirements.txt
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64 HADOOP_HOME=/usr/local/hadoop SPARK_HOME=$HOME/spark
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop PYSPARK_PYTHON=$HOME/mbg-venv/bin/python3
scripts/start_all.sh start
python pipeline/luigi_pipeline.py --run-id demo-1
```
Agar MapReduce berjalan di YARN (bukan LocalJobRunner), `mapred-site.xml` harus berisi `mapreduce.framework.name=yarn`
dan ResourceManager hidup; cek dengan `yarn application -list -appStates ALL` setelah tahap 3.

UI Luigi (untuk bukti/screenshot): jalankan central scheduler di terminal lain, lalu pakai `--scheduler`.

```bash
luigid --port 8082                                 # terminal terpisah, UI di http://localhost:8082
python pipeline/luigi_pipeline.py --scheduler --run-id demo-ui
```

Folder `pipeline/oozie/` disimpan sebagai arsip desain awal dan tidak dipakai lagi.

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
