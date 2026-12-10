"""Load Hadoop Streaming batch output from HDFS to MongoDB Atlas."""

import json
import os
from datetime import datetime, timezone

from dotenv import load_dotenv
from pymongo import MongoClient, UpdateOne
from pyspark.sql import SparkSession

load_dotenv()

HDFS_BASE = os.environ.get("HDFS_BASE", "").rstrip("/")
HDFS_BATCH_OUTPUT = os.environ.get("HDFS_BATCH_OUTPUT", f"{HDFS_BASE}/batch/output/part-*")
DB_NAME = os.environ.get("MONGO_DB", "mbg")


def main():
    spark = SparkSession.builder.appName("MBG_Load_Batch_Atlas").getOrCreate()
    sc = spark.sparkContext

    lines = sc.textFile(HDFS_BATCH_OUTPUT).collect()

    mongo_uri = os.environ["MONGO_URI"]
    client = MongoClient(mongo_uri)
    db = client[DB_NAME]

    ops = []
    for line in lines:
        line = line.strip()
        if not line or "\t" not in line:
            continue
        key, json_str = line.split("\t", 1)
        doc = json.loads(json_str)
        province, distance_bin = key.split("|", 1)
        doc_id = key.replace("|", "__")
        doc.update({
            "_id": doc_id,
            "province": province,
            "distance_bin": distance_bin,
            "layer": "batch",
        })
        ops.append(UpdateOne({"_id": doc_id}, {"$set": doc}, upsert=True))

    if ops:
        db.batch_province_summary.bulk_write(ops)

    db.data_quality_log.insert_one({
        "layer": "batch",
        "ts": datetime.now(timezone.utc).isoformat(),
        "records_upserted": len(ops),
    })

    spark.stop()


if __name__ == "__main__":
    main()
