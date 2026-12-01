PART B — YOUR MANUAL LABOR
Reference tutorial. Do not feed to coding agent. The agent's README.md will repeat the run commands; use that as day-to-day reference. This section is for setup.

B.1 WSL Setup
□ WSL2 Ubuntu 22.04
□ sudo apt update && sudo apt install -y openjdk-8-jdk python3 python3-pip python3-venv
□ echo 'export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64' >> ~/.bashrc
B.2 Hadoop 3.3.x (pseudo-distributed)
□ Download, extract to /opt/hadoop, set HADOOP_HOME
□ Edit core-site.xml: fs.defaultFS = hdfs://localhost:9000
□ Edit hdfs-site.xml: dfs.replication = 1, name/data dirs
□ Edit mapred-site.xml: mapreduce.framework.name = yarn + yarn.app.mapreduce.am.env = HADOOP_MAPRED_HOME=$HADOOP_HOME + mapreduce.{map,reduce}.env = HADOOP_MAPRED_HOME=$HADOOP_HOME
□ Edit yarn-site.xml: yarn.nodemanager.aux-services = mapreduce_shuffle + yarn.nodemanager.env-whitelist = JAVA_HOME,HADOOP_COMMON_HOME,HADOOP_HDFS_HOME,HADOOP_CONF_DIR,CLASSPATH_PREPEND_DISTCACHE,HADOOP_YARN_HOME,HADOOP_MAPRED_HOME
□ hdfs namenode -format (once)
□ start-dfs.sh && start-yarn.sh; jps shows 5 daemons
□ Verify: hdfs dfs -ls / and http://localhost:8088
B.3 Spark 3.5.x
□ Extract to /opt/spark, set SPARK_HOME, add to PATH
□ spark-submit --version works
B.4 Oozie 5.2.x
□ Extract to /opt/oozie, set OOZIE_HOME
□ Edit conf/oozie-site.xml:
oozie.service.HadoopAccessorService.hadoop.configurations = *=/opt/hadoop/etc/hadoop

oozie.service.JPAService.jdbc.url = jdbc:derby://localhost:1527/oozie;create=true

□ Setup Derby: $OOZIE_HOME/bin/ooziedb.sh create -sqlfile oozie.sql -run
□ Deploy sharelib: $OOZIE_HOME/bin/oozie-setup.sh sharelib create -fs hdfs://localhost:9000
□ $OOZIE_HOME/bin/oozied.sh start
□ Verify: http://localhost:11000/oozie and oozie admin -status → NORMAL
B.5 MongoDB Atlas
□ Free M0 cluster
□ DB user (read/write on mbg_db)
□ Network Access: 0.0.0.0/0 (demo only — note in report)
□ Copy connection string into pipeline/.env as MONGO_URI
□ Smoke: python -c "from pymongo import MongoClient; import os; from dotenv import load_dotenv; load_dotenv(); print(MongoClient(os.environ['MONGO_URI']).server_info())"
B.6 Data Prep
□ Copy Kaggle CSV → data/raw/mbg.csv
□ Copy GeoJSON → data/raw/provinces.geojson
□ Fill province_mapping.csv manually (38 rows) — do NOT let agent guess; mapping requires human judgment
□ Verify 38 rows, all names match one side
B.7 Run Pipeline
□ Dry run first (manual, no Oozie): run each script in order per README.md
□ Verify 3 collections in Atlas populated: pca_kitchens (~13k), batch_province_summary (~100–150), stream_province_summary (~100–150 with history)
□ Then Oozie: upload workflow hdfs dfs -put pipeline/oozie /user/$USER/oozie/mbg
□ Submit: oozie job -oozie http://localhost:11000/oozie -config job.properties -run
B.8 Evidence Capture
□ evidence/yarn_parallelism.png — YARN UI showing 4 map + 2 reduce
□ evidence/oozie_success.png — Oozie UI, 5 actions SUCCEEDED
□ evidence/atlas_counts.png — 3 collections + counts
□ evidence/ui_choropleth.png, ui_scatter.png, ui_convergence.png
□ evidence/workflow_demo.mp4 — 1–2 min screen record (Oozie UI + YARN UI during run)
Appendix — Locked Decisions
PCA only in pca_kitchens (scatter). Aggregates use raw columns.

PCA fit once in ETL, saved as PipelineModel. Not called in streaming path.

Split 10k/3k = methodological simulation. 10 replay files, ~300 rows each.

Hadoop = batch layer, Spark Streaming = speed layer. No crossover.

Hadoop Streaming = batch. Python mapper/reducer. No Java written by us.

Hadoop does not write to Mongo. load_batch_to_atlas.py does.

protein_mix in streaming = sum of counts, not average.

batch_id from _filename, not Spark batchId.

Replay file format = CSV, 8 columns, distance_bin pre-populated, no header.

Streaming startup = drop stream_province_summary before run.

Parallelism demo = 4 split files + 2 reducers.

Oozie = shell-action for every step.

WSL = all processing. Windows = presentation only. Atlas = cloud.