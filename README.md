# MBG Processing

## Setup

### 1. Python Pipeline
```bash
cd pipeline
pip install -r requirements.txt
cp .env.example .env
# Set MONGO_URI in pipeline/.env
```

### 2. Data Files
- Place `mbg.csv` at `data/raw/mbg.csv`.
- Copy `data/raw/province_mapping.template.csv` to `data/raw/province_mapping.csv` and fill in the 38 province rows (`kaggle_name,geojson_name,province_code`).

### 3. Presentation Layer
```bash
# Express server
cd presentation/server
npm install
cp .env.example .env
# Set MONGO_URI in presentation/server/.env

# React client
cd ../client
npm install
```

## Run Pipeline Manually (in order)

```bash
export MONGO_URI="mongodb+srv://<user>:<password>@<cluster>/"

# 1. ETL + PCA
spark-submit pipeline/etl_job.py

# 2. Deterministic Batch / Stream Split
python3 pipeline/split_batch_stream.py

# 3. Hadoop Streaming MapReduce (Batch Layer)
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming.jar \
  -files pipeline/mapper.py,pipeline/reducer.py \
  -mapper mapper.py \
  -reducer reducer.py \
  -D mapreduce.job.reduces=2 \
  -input /batch/part-*.csv \
  -output /batch/output

# 4. Load Batch Summary to MongoDB Atlas
spark-submit pipeline/load_batch_to_atlas.py

# 5. Streaming Layer (DEMO_MODE=1 for 15s interval, 0 for 60s)
DEMO_MODE=1 spark-submit pipeline/streaming_job.py
```

## Run via Oozie

```bash
hdfs dfs -mkdir -p /user/$USER/oozie/mbg
hdfs dfs -put -f pipeline/oozie/workflow.xml /user/$USER/oozie/mbg/
hdfs dfs -put -f pipeline/etl_job.py pipeline/split_batch_stream.py pipeline/mapper.py pipeline/reducer.py pipeline/load_batch_to_atlas.py pipeline/streaming_job.py /user/$USER/oozie/mbg/

oozie job -oozie http://localhost:11000/oozie -config pipeline/oozie/job.properties -run
```

## Run Presentation

```bash
# Terminal 1: Express API (http://localhost:3000)
cd presentation/server && npm start

# Terminal 2: React UI (http://localhost:5173)
cd presentation/client && npm run dev
```
