"""Spark Structured Streaming job for MBG replay_staging -> stream_province_summary."""

import os
import re
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from pymongo import MongoClient
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

load_dotenv()

REPLAY_STAGING_DIR = Path("data/staging/replay_staging")
STREAM_INPUT_DIR = Path("stream_input")
CHECKPOINT_PATH = "hdfs:///checkpoints/stream"
DB_NAME = "mbg"

EXPLICIT_SCHEMA = StructType([
    StructField("distribution_id", StringType(), True),
    StructField("province", StringType(), True),
    StructField("distance_bin", StringType(), True),
    StructField("kitchen_daily_capacity_portions", IntegerType(), True),
    StructField("raw_ingredient_cost_per_portion_idr", DoubleType(), True),
    StructField("transit_time_minutes", DoubleType(), True),
    StructField("delivery_distance_km", DoubleType(), True),
    StructField("protein_type", StringType(), True),
])


def feeder_loop(interval_sec: int):
    """Move one CSV file per interval from replay_staging/ to stream_input/."""
    STREAM_INPUT_DIR.mkdir(parents=True, exist_ok=True)
    files = sorted(REPLAY_STAGING_DIR.glob("part-*.csv"))
    for fpath in files:
        time.sleep(interval_sec)
        dest = STREAM_INPUT_DIR / fpath.name
        os.rename(fpath, dest)


def extract_batch_id(filename: str) -> int:
    """Extract numeric batch_id from filename (e.g. part-00001.csv -> 1)."""
    match = re.search(r"part-(\d+)\.csv", filename or "")
    return int(match.group(1)) if match else 0


def process_batch(batch_df, _spark_batch_id):
    """Aggregate micro-batch and perform read-then-write incremental upsert to MongoDB."""
    if batch_df.rdd.isEmpty():
        return

    mongo_uri = os.environ["MONGO_URI"]
    db = MongoClient(mongo_uri)[DB_NAME]

    rows = batch_df.collect()
    # Group rows by (province, distance_bin, batch_id)
    groups: dict[tuple[str, str, int], list] = {}
    for row in rows:
        b_id = extract_batch_id(row["_filename"])
        key = (row["province"], row["distance_bin"], b_id)
        groups.setdefault(key, []).append(row)

    now_iso = datetime.now(timezone.utc).isoformat()
    total_processed = 0

    for (province, distance_bin, b_id), group_rows in groups.items():
        new_count = len(group_rows)
        total_processed += new_count

        new_avg_cap = sum(r["kitchen_daily_capacity_portions"] for r in group_rows) / new_count
        new_avg_cost = sum(r["raw_ingredient_cost_per_portion_idr"] for r in group_rows) / new_count
        new_avg_transit = sum(r["transit_time_minutes"] for r in group_rows) / new_count
        new_avg_dist = sum(r["delivery_distance_km"] for r in group_rows) / new_count

        new_protein: dict[str, int] = {}
        for r in group_rows:
            pt = r["protein_type"]
            new_protein[pt] = new_protein.get(pt, 0) + 1

        doc_id = f"{province}__{distance_bin}"
        existing = db.stream_province_summary.find_one({"_id": doc_id})

        if existing:
            old_count = existing.get("kitchen_count", 0)
            combined_count = old_count + new_count
            merged_cap = (existing["avg_capacity_portions"] * old_count + new_avg_cap * new_count) / combined_count
            merged_cost = (existing["avg_cost_per_portion_idr"] * old_count + new_avg_cost * new_count) / combined_count
            merged_transit = (existing["avg_transit_minutes"] * old_count + new_avg_transit * new_count) / combined_count
            merged_dist = (existing["avg_distance_km"] * old_count + new_avg_dist * new_count) / combined_count

            merged_protein = dict(existing.get("protein_mix", {}))
            for k, v in new_protein.items():
                merged_protein[k] = merged_protein.get(k, 0) + v
        else:
            combined_count = new_count
            merged_cap = new_avg_cap
            merged_cost = new_avg_cost
            merged_transit = new_avg_transit
            merged_dist = new_avg_dist
            merged_protein = new_protein

        history_entry = {
            "batch_id": b_id,
            "avg_cost": round(merged_cost, 2),
            "kitchen_count": combined_count,
            "ts": now_iso,
        }

        db.stream_province_summary.update_one(
            {"_id": doc_id},
            {
                "$set": {
                    "_id": doc_id,
                    "province": province,
                    "distance_bin": distance_bin,
                    "layer": "stream",
                    "kitchen_count": combined_count,
                    "avg_capacity_portions": round(merged_cap, 2),
                    "avg_cost_per_portion_idr": round(merged_cost, 2),
                    "avg_transit_minutes": round(merged_transit, 2),
                    "avg_distance_km": round(merged_dist, 2),
                    "protein_mix": merged_protein,
                },
                "$push": {"history": history_entry},
            },
            upsert=True,
        )

    db.data_quality_log.insert_one({
        "layer": "stream",
        "ts": now_iso,
        "records_processed": total_processed,
    })


def main():
    spark = SparkSession.builder.appName("MBG_Streaming").getOrCreate()

    # Delete checkpoint at startup for clean demo runs
    hadoop_conf = spark._jsc.hadoopConfiguration()
    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(hadoop_conf)
    ckpt_path = spark._jvm.org.apache.hadoop.fs.Path(CHECKPOINT_PATH)
    if fs.exists(ckpt_path):
        fs.delete(ckpt_path, True)

    # Demo simplification: drop stream_province_summary before stream starts
    mongo_uri = os.environ["MONGO_URI"]
    MongoClient(mongo_uri)[DB_NAME].stream_province_summary.drop()

    interval = 15 if os.environ.get("DEMO_MODE", "0") == "1" else 60
    threading.Thread(target=feeder_loop, args=(interval,), daemon=True).start()

    STREAM_INPUT_DIR.mkdir(parents=True, exist_ok=True)
    stream_df = (
        spark.readStream
        .schema(EXPLICIT_SCHEMA)
        .csv(str(STREAM_INPUT_DIR))
        .withColumn("_filename", F.input_file_name())
    )

    query = (
        stream_df.writeStream
        .trigger(processingTime="10 seconds")
        .option("checkpointLocation", CHECKPOINT_PATH)
        .foreachBatch(process_batch)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
