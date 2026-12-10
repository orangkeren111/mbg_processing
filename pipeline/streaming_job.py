"""Spark Structured Streaming job (speed layer) for MBG.

Alur: feeder thread memindahkan 1 berkas per interval dari replay_staging/ ke stream_input/
(berkas rusak dikarantina ke bad_files/) -> readStream -> foreachBatch: terapkan model PCA
yang sudah di-fit di ETL, agregasi per (province, distance_bin), upsert idempoten ke
koleksi stream_province_summary.
"""

import csv
import math
import os
import re
import shutil
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

# pymongo dan pyspark diimpor lazy (di dalam fungsi) supaya logika murni di berkas ini
# (validate_file, extract_batch_id, merge_summary) bisa dites tanpa Spark/Mongo.

load_dotenv()

REPO_ROOT = Path(__file__).resolve().parent.parent
REPLAY_STAGING_DIR = Path(os.environ.get("REPLAY_STAGING_DIR", REPO_ROOT / "data/staging/replay_staging"))
STREAM_INPUT_DIR = Path(os.environ.get("STREAM_INPUT_DIR", REPO_ROOT / "stream_input"))
BAD_FILES_DIR = Path(os.environ.get("BAD_FILES_DIR", REPO_ROOT / "bad_files"))
HDFS_BASE = os.environ.get("HDFS_BASE", "").rstrip("/")
CHECKPOINT_PATH = os.environ.get("CHECKPOINT_PATH", f"{HDFS_BASE}/checkpoints/stream")
PCA_MODEL_PATH = os.environ.get("PCA_MODEL_PATH", f"{HDFS_BASE}/models/pca_pipeline")
DB_NAME = os.environ.get("MONGO_DB", "mbg")
VALID_BINS = {"short", "medium", "long"}
MAX_DISTANCE_KM = 100.0

def explicit_schema():
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

    return StructType([
        StructField("distribution_id", StringType(), True),
        StructField("province", StringType(), True),
        StructField("distance_bin", StringType(), True),
        StructField("kitchen_daily_capacity_portions", IntegerType(), True),
        StructField("raw_ingredient_cost_per_portion_idr", DoubleType(), True),
        StructField("transit_time_minutes", DoubleType(), True),
        StructField("delivery_distance_km", DoubleType(), True),
        StructField("protein_type", StringType(), True),
    ])


_mongo_client = None
PROCESSED_FILES: set[str] = set()  # nama berkas yang sudah selesai diproses oleh foreachBatch


def get_db():
    """Satu MongoClient per proses (dipakai driver dan feeder thread)."""
    global _mongo_client
    if _mongo_client is None:
        from pymongo import MongoClient

        _mongo_client = MongoClient(os.environ["MONGO_URI"])
    return _mongo_client[DB_NAME]


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def validate_file(path: Path):
    """Cek struktur berkas replay: 8 kolom, tipe numerik, distance_bin valid.

    Return (True, "") jika valid, atau (False, alasan) bila terjadi schema drift.
    """
    try:
        with open(path, newline="", encoding="utf-8") as fh:
            rows = [r for r in csv.reader(fh) if r]
    except (OSError, UnicodeDecodeError, csv.Error) as exc:
        return False, f"unreadable: {exc}"
    if not rows:
        return False, "empty_file"
    for i, row in enumerate(rows, start=1):
        if len(row) != 8:
            return False, f"line {i}: expected 8 columns, got {len(row)}"
        dist_id, province, dbin, cap, cost, transit, dist, protein = (c.strip() for c in row)
        if not dist_id or not province or not protein:
            return False, f"line {i}: empty id/province/protein"
        if dbin not in VALID_BINS:
            return False, f"line {i}: invalid distance_bin '{dbin}'"
        try:
            int(cap)
            vals = [float(cost), float(transit), float(dist)]
        except ValueError as exc:
            return False, f"line {i}: non-numeric value ({exc})"
        if any(math.isnan(v) or math.isinf(v) for v in vals) or not 0 <= vals[2] <= MAX_DISTANCE_KM:
            return False, f"line {i}: numeric value out of range"
    return True, ""


def feeder_loop(interval_sec: int, done_event: threading.Event):
    """Pindahkan 1 berkas per interval dari replay_staging/ ke stream_input/.

    Tidur dulu sebelum rename pertama. Berkas yang gagal validasi (schema drift)
    dipindahkan ke bad_files/ dan dicatat di data_quality_log, tidak diproses Spark.
    """
    try:
        STREAM_INPUT_DIR.mkdir(parents=True, exist_ok=True)
        BAD_FILES_DIR.mkdir(parents=True, exist_ok=True)
        while True:
            if not sorted(REPLAY_STAGING_DIR.glob("part-*.csv")):
                break
            time.sleep(interval_sec)
            files = sorted(REPLAY_STAGING_DIR.glob("part-*.csv"))
            if not files:
                break
            fpath = files[0]
            ok, reason = validate_file(fpath)
            if ok:
                os.rename(fpath, STREAM_INPUT_DIR / fpath.name)
                print(f"[feeder] {fpath.name} -> stream_input/")
            else:
                shutil.move(str(fpath), str(BAD_FILES_DIR / fpath.name))
                print(f"[feeder] {fpath.name} REJECTED -> bad_files/ ({reason})")
                get_db().data_quality_log.insert_one({
                    "layer": "stream",
                    "event": "bad_file",
                    "file": fpath.name,
                    "reason": reason,
                    "ts": now_iso(),
                })
    finally:
        done_event.set()


def extract_batch_id(filename: str) -> int:
    """Ambil nomor urut dari nama berkas (part-00001.csv -> 1); 0 bila tidak ada."""
    match = re.search(r"part-(\d+)", os.path.basename(filename or ""))
    return int(match.group(1)) if match else 0


def merge_summary(existing, new_stats, n, protein, batch_id):
    """Gabungkan statistik satu (province, distance_bin, batch_id) ke dokumen yang sudah ada.

    existing: dokumen stream_province_summary (atau None). new_stats: dict rata-rata batch ini
    (kunci avg_*). n: jumlah baris. protein: dict protein -> jumlah. Return None bila batch_id
    sudah pernah diproses (idempoten), selain itu dict field baru: kitchen_count, protein_mix, avg_*.
    """
    if existing and batch_id in existing.get("processed_batch_ids", []):
        return None
    if existing:
        old_n = existing.get("kitchen_count", 0)
        combined = old_n + n
        merged = {k: (existing.get(k, 0.0) * old_n + v * n) / combined for k, v in new_stats.items()}
        mix = dict(existing.get("protein_mix", {}))
        for k, v in protein.items():
            mix[k] = mix.get(k, 0) + v
    else:
        combined = n
        merged = dict(new_stats)
        mix = dict(protein)
    result = {k: round(v, 4 if k.startswith("avg_pc") else 2) for k, v in merged.items()}
    result["kitchen_count"] = combined
    result["protein_mix"] = mix
    return result


def make_process_batch(pca_model):
    """Buat fungsi foreachBatch yang memakai model PCA (di-fit sekali di ETL)."""
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F

    def process_batch(batch_df, _spark_batch_id):
        if batch_df.rdd.isEmpty():
            return

        # Fitur turunan sama seperti di ETL, lalu transform dengan model PCA tersimpan.
        feat_df = (
            batch_df
            .withColumn(
                "cost_per_km",
                F.when(F.col("delivery_distance_km") > 0,
                       F.col("raw_ingredient_cost_per_portion_idr") / F.col("delivery_distance_km"))
                .otherwise(F.lit(0.0)),
            )
            .withColumn(
                "capacity_per_min",
                F.when(F.col("transit_time_minutes") > 0,
                       F.col("kitchen_daily_capacity_portions") / F.col("transit_time_minutes"))
                .otherwise(F.lit(0.0)),
            )
        )
        scored = (
            pca_model.transform(feat_df)
            .withColumn("pca_arr", vector_to_array(F.col("pca_features")))
            .withColumn("pc1", F.col("pca_arr")[0])
            .withColumn("pc2", F.col("pca_arr")[1])
            .withColumn("pc3", F.col("pca_arr")[2])
            .select(
                "province", "distance_bin", "kitchen_daily_capacity_portions",
                "raw_ingredient_cost_per_portion_idr", "transit_time_minutes",
                "delivery_distance_km", "protein_type", "pc1", "pc2", "pc3", "_filename",
            )
        )
        rows = scored.collect()

        # Satu batch_id hanya boleh diproses dari satu berkas: kiriman ganda/terlambat dengan
        # nomor yang sama (nama berkas berbeda) pada micro-batch yang sama dibuang.
        canonical_file: dict[int, str] = {}
        for fname in sorted({os.path.basename(r["_filename"]) for r in rows}):
            canonical_file.setdefault(extract_batch_id(fname), fname)
        duplicate_rows = 0
        deduped_rows = []
        for row in rows:
            fname = os.path.basename(row["_filename"])
            if canonical_file[extract_batch_id(fname)] == fname:
                deduped_rows.append(row)
            else:
                duplicate_rows += 1

        groups: dict[tuple[str, str, int], list] = {}
        for row in deduped_rows:
            key = (row["province"], row["distance_bin"], extract_batch_id(row["_filename"]))
            groups.setdefault(key, []).append(row)

        db = get_db()
        ts = now_iso()
        total_processed = 0
        skipped_groups = 0

        # Urutkan per batch_id supaya riwayat konvergensi berurutan.
        for (province, distance_bin, b_id), group_rows in sorted(groups.items(), key=lambda kv: (kv[0][2], kv[0][0], kv[0][1])):
            doc_id = f"{province}__{distance_bin}"
            existing = db.stream_province_summary.find_one({"_id": doc_id})

            n = len(group_rows)

            def avg(field):
                return sum(r[field] for r in group_rows) / n

            new = {
                "avg_capacity_portions": avg("kitchen_daily_capacity_portions"),
                "avg_cost_per_portion_idr": avg("raw_ingredient_cost_per_portion_idr"),
                "avg_transit_minutes": avg("transit_time_minutes"),
                "avg_distance_km": avg("delivery_distance_km"),
                "avg_pc1": avg("pc1"),
                "avg_pc2": avg("pc2"),
                "avg_pc3": avg("pc3"),
            }
            new_protein: dict[str, int] = {}
            for r in group_rows:
                new_protein[r["protein_type"]] = new_protein.get(r["protein_type"], 0) + 1

            # Idempoten: batch_id yang sudah pernah diproses (kedatangan ganda/terlambat) dilewati.
            merged_fields = merge_summary(existing, new, n, new_protein, b_id)
            if merged_fields is None:
                skipped_groups += 1
                continue
            total_processed += n
            combined = merged_fields["kitchen_count"]

            update_set = {"province": province, "distance_bin": distance_bin, "layer": "stream"}
            update_set.update(merged_fields)
            merged = merged_fields

            db.stream_province_summary.update_one(
                {"_id": doc_id},
                {
                    "$set": update_set,
                    "$push": {"history": {
                        "batch_id": b_id,
                        "avg_cost": round(merged["avg_cost_per_portion_idr"], 2),
                        "kitchen_count": combined,
                        "ts": ts,
                    }},
                    "$addToSet": {"processed_batch_ids": b_id},
                },
                upsert=True,
            )

        db.data_quality_log.insert_one({
            "layer": "stream",
            "ts": ts,
            "files": sorted({os.path.basename(r["_filename"]) for r in rows}),
            "records_processed": total_processed,
            "duplicate_groups_skipped": skipped_groups,
            "duplicate_rows_skipped": duplicate_rows,
        })
        PROCESSED_FILES.update(os.path.basename(r["_filename"]) for r in rows)

    return process_batch


def reset_checkpoint(spark):
    """Hapus checkpoint lama supaya setiap demo mulai bersih (path bisa HDFS atau file://)."""
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(CHECKPOINT_PATH)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if fs.exists(path):
        fs.delete(path, True)


def main():
    from pyspark.ml import PipelineModel
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = SparkSession.builder.appName("MBG_Streaming").getOrCreate()

    reset_checkpoint(spark)

    # Penyederhanaan demo: kosongkan stream_province_summary sebelum stream dimulai.
    get_db().stream_province_summary.drop()

    # Bersihkan stream_input lama; replay_staging diisi oleh split_batch_stream.py.
    if STREAM_INPUT_DIR.exists():
        shutil.rmtree(STREAM_INPUT_DIR)
    STREAM_INPUT_DIR.mkdir(parents=True, exist_ok=True)

    pca_model = PipelineModel.load(PCA_MODEL_PATH)

    interval = 15 if os.environ.get("DEMO_MODE", "0") == "1" else 60
    feeder_done = threading.Event()
    threading.Thread(target=feeder_loop, args=(interval, feeder_done), daemon=True).start()

    stream_df = (
        spark.readStream
        .schema(explicit_schema())
        .csv(STREAM_INPUT_DIR.resolve().as_uri())
        .withColumn("_filename", F.input_file_name())
    )

    query = (
        stream_df.writeStream
        .trigger(processingTime="10 seconds")
        .option("checkpointLocation", CHECKPOINT_PATH)
        .foreachBatch(make_process_batch(pca_model))
        .start()
    )

    # Berhenti otomatis setelah semua berkas replay habis diproses (agar workflow Oozie
    # bisa selesai). Set STREAM_EXIT_WHEN_DONE=0 untuk tetap berjalan.
    if os.environ.get("STREAM_EXIT_WHEN_DONE", "1") == "1":
        idle_checks = 0
        while query.isActive:
            time.sleep(5)
            pending = {p.name for p in STREAM_INPUT_DIR.glob("*.csv")} - PROCESSED_FILES
            busy = query.status.get("isTriggerActive")
            if feeder_done.is_set() and not pending and not busy:
                idle_checks += 1
            else:
                idle_checks = 0
            if idle_checks >= 2:
                query.stop()
                break
    else:
        query.awaitTermination()


if __name__ == "__main__":
    main()
