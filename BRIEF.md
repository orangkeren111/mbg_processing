PART A — CODING AGENT DELIVERABLES
A.0 File Manifest (24 files — agent must produce all)
Pipeline Python (6):

pipeline/etl_job.py

pipeline/split_batch_stream.py

pipeline/mapper.py

pipeline/reducer.py

pipeline/load_batch_to_atlas.py

pipeline/streaming_job.py

Orkestrasi (1) — Luigi, menggantikan Oozie:

pipeline/luigi_pipeline.py

(pipeline/oozie/workflow.xml dan job.properties disimpan sebagai arsip, tidak dipakai)

Support (4):

pipeline/requirements.txt

pipeline/.env.example

data/raw/province_mapping.template.csv (empty template, columns only)

README.md (run commands — you execute them, agent only writes)

Presentation — Express (3):

presentation/server/package.json

presentation/server/.env.example

presentation/server/index.js

Presentation — React (9):

presentation/client/package.json

presentation/client/vite.config.js

presentation/client/index.html

presentation/client/src/main.jsx

presentation/client/src/App.jsx

presentation/client/src/api.js

presentation/client/src/views/Choropleth.jsx

presentation/client/src/views/ScatterPCA.jsx

presentation/client/src/views/Convergence.jsx

A.1 Pipeline Python — Specs
etl_job.py
Read: data/raw/mbg.csv with explicit StructType (no infer)

Cleaning: cast types, null flags → data_quality_log, dropDuplicates(["distribution_id"]), validate delivery_distance_km ∈ [0,100] → invalid_records, standardize categoricals

Augment: join province_mapping.csv (adds province_code + geojson_name); compute cost_per_km, capacity_per_min; compute distance_bin (short ≤5, medium 5–10, long >10)

PCA: VectorAssembler (6 features: capacity, cost, distance, transit, cost_per_km, capacity_per_min) → StandardScaler(withMean, withStd) → PCA(k=3). Fit once, save PipelineModel to hdfs:///models/pca_pipeline. Extract pc1/pc2/pc3.

Write:

hdfs:///clean/cleaned.parquet

hdfs:///clean/cleaned.csv — exactly 8 columns, no header, no spaces: distribution_id,province,distance_bin,kitchen_daily_capacity_portions,raw_ingredient_cost_per_portion_idr,transit_time_minutes,delivery_distance_km,protein_type

Mongo pca_kitchens (13k docs), data_quality_log, invalid_records

.env: read MONGO_URI via os.environ

split_batch_stream.py
Read: HDFS /clean/cleaned.csv

Split: deterministic (hash of distribution_id, seed fixed) → 10000 batch, 3000 streaming

Batch: write 4 files /batch/part-0000{0..3}.csv (~2500 rows each, no header)

Streaming: write 10 files data/staging/replay_staging/part-0000{1..10}.csv (~300 rows each, no header)

mapper.py
Read stdin CSV (8 fields, no header)

Emit: key = province|distance_bin, value = 1\tcapacity\tcost\ttransit\tdistance\tprotein_type

Skip malformed lines, log to stderr

reducer.py
Read stdin (sorted by key), aggregate per key:

kitchen_count (sum)

avg_capacity_portions, avg_cost_per_portion_idr, avg_transit_minutes, avg_distance_km (sum/count)

protein_mix — sum of counts per protein_type (NOT average)

Emit: key \t {json} — exact format:

text
Jawa Barat|short	{"kitchen_count":187,"avg_capacity_portions":2310.4,"avg_cost_per_portion_idr":11870,"avg_transit_minutes":19.2,"avg_distance_km":3.1,"protein_mix":{"Ayam":102,"Ikan":48,"Telur":30,"Tahu/Tempe":7}}
load_batch_to_atlas.py
Read all part files from hdfs:///batch/output/ (glob, not just part-00000)

Parse key\t{json}, replace | → __ for _id

Upsert to batch_province_summary with "layer":"batch"

Write batch-layer entry to data_quality_log

streaming_job.py
Feeder thread (daemon=True): os.rename one file per interval from replay_staging/ → stream_input/. INTERVAL=60 default, DEMO_MODE=1 → 15. Sleep before first rename.

Read: spark.readStream.schema(EXPLICIT_SCHEMA).csv("stream_input/") + input_file_name() as _filename

Trigger: processingTime="10 seconds"; checkpoint at hdfs:///checkpoints/stream — deleted at startup

foreachBatch:

Extract batch_id from _filename (part-00001.csv → 1) — NOT Spark's batchId

Aggregate per province|distance_bin: kitchen_count, avg capacity/cost/transit/distance, protein_mix (sum of counts)

Upsert (read-then-write):

Numeric: (old_avg × old_count + new_avg × new_count) / (old_count + new_count)

protein_mix: sum counts per key

$push to history: {"batch_id": N, "avg_cost": ..., "kitchen_count": ..., "ts": ISO8601}

Write stream-layer data_quality_log entry

Startup: drop stream_province_summary before stream starts (demo simplification — comment in code)

Schema: same as batch + "layer":"stream" + "history":[...]

A.2 Orkestrasi — Luigi (menggantikan Oozie)
Oozie 5.2.1 tidak bisa dibangun untuk Hadoop 3, jadi orkestrasi memakai Luigi (pip install luigi).
pipeline/luigi_pipeline.py — rantai linear 5 task, masing-masing menjalankan perintah shell yang sama dengan aksi Oozie lama:

Task	Command	requires()
EtlTask	spark-submit pipeline/etl_job.py	-
SplitTask	python split_batch_stream.py	EtlTask
BatchMapReduceTask	hdfs dfs -rm -r -f /batch/output; hadoop jar hadoop-streaming-*.jar -D mapreduce.job.reduces=2 -files mapper.py,reducer.py -mapper "python3 mapper.py" -reducer "python3 reducer.py" -input /batch/part-*.csv -output /batch/output	SplitTask
LoadBatchTask	spark-submit pipeline/load_batch_to_atlas.py	BatchMapReduceTask
StreamingTask	STREAM_EXIT_WHEN_DONE=1 spark-submit pipeline/streaming_job.py	LoadBatchTask
MbgPipeline	WrapperTask	StreamingTask

output(): LocalTarget luigi_markers/<run_id>/<tahap>.done (JSON: waktu selesai, durasi, path log). Task yang outputnya sudah ada dilewati.

Gagal = exit code != 0 -> task FAILED, task berikutnya tidak jalan (setara <error to="fail"/>).

MONGO_URI dibaca dari pipeline/.env oleh tiap skrip (tidak dilewatkan lewat Luigi).

UI: luigid --port 8082 + python pipeline/luigi_pipeline.py --scheduler

A.3 Presentation — Specs
Express (server/index.js)
Port 3000, CORS for localhost:5173

Endpoints:

GET /api/choropleth → batch_province_summary grouped by province

GET /api/scatter → pca_kitchens (sample 2000)

GET /api/convergence/:province/:bin → {batch, stream_history}

GET /api/provinces → distinct provinces

GET /health → 200

MONGO_URI from env, never in client

React 3 views
Choropleth (react-simple-maps): join batch_province_summary with GeoJSON via geojson_name, color by kitchen_count, tooltip

ScatterPCA (recharts): x=pc1, y=pc2, color=province, size=kitchen_daily_capacity_portions. Quadrant labels: big+near / big+far / small+near / small+far

Convergence (recharts): province+bin selector → line of stream_history[].avg_cost per batch_id + horizontal reference line at batch.avg_cost. X-axis = batch_id 1..10

A.4 Support Files
pipeline/requirements.txt: pyspark==3.5.*, pymongo, python-dotenv

pipeline/.env.example: MONGO_URI=, DEMO_MODE=0

data/raw/province_mapping.template.csv: header kaggle_name,geojson_name,province_code + 0 rows (you fill 38)

README.md: exact run commands (order, env vars, Luigi run) — reference for YOU