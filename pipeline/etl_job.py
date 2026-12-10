"""ETL & PCA Spark job for MBG processing.

Tahapan: baca CSV Kaggle (26 kolom) -> cleaning (null/duplikat/rentang) -> augmentasi
(join pemetaan provinsi, rasio, distance_bin) -> PCA k=3 (fit sekali, disimpan) ->
tulis HDFS (parquet + CSV 8 kolom) dan MongoDB Atlas.
"""

import os
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from pymongo import MongoClient
from pyspark.ml import Pipeline
from pyspark.ml.feature import PCA, StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

load_dotenv()

# File lokal dibaca dengan awalan file:// supaya tidak terbaca sebagai HDFS ketika
# fs.defaultFS=hdfs://... Semua path bisa di-override lewat environment.
REPO_ROOT = Path(__file__).resolve().parent.parent
HDFS_BASE = os.environ.get("HDFS_BASE", "").rstrip("/")  # kosong -> "/clean/..." lewat fs.defaultFS


def _local_uri(path: Path) -> str:
    return path.resolve().as_uri()


RAW_DATA_PATH = os.environ.get("RAW_DATA_PATH", _local_uri(REPO_ROOT / "data/raw/mbg.csv"))
PROVINCE_MAPPING_PATH = os.environ.get(
    "PROVINCE_MAPPING_PATH", _local_uri(REPO_ROOT / "data/raw/province_mapping.csv")
)
CLEAN_PARQUET_PATH = os.environ.get("CLEAN_PARQUET_PATH", f"{HDFS_BASE}/clean/cleaned.parquet")
CLEAN_CSV_PATH = os.environ.get("CLEAN_CSV_PATH", f"{HDFS_BASE}/clean/cleaned.csv")
PCA_MODEL_PATH = os.environ.get("PCA_MODEL_PATH", f"{HDFS_BASE}/models/pca_pipeline")
DB_NAME = os.environ.get("MONGO_DB", "mbg")

MAX_DISTANCE_KM = 100.0
DEFAULT_PROTEIN = "Unknown"

# Skema eksplisit untuk SEMUA 26 kolom file Kaggle. Urutan harus sama dengan header CSV,
# karena Spark memetakan skema berdasarkan posisi kolom.
MBG_SCHEMA = StructType([
    StructField("distribution_id", StringType(), True),
    StructField("province", StringType(), True),
    StructField("regional_cluster", StringType(), True),
    StructField("beneficiary_category", StringType(), True),
    StructField("kitchen_daily_capacity_portions", IntegerType(), True),
    StructField("raw_ingredient_cost_per_portion_idr", DoubleType(), True),
    StructField("protein_type", StringType(), True),
    StructField("delivery_distance_km", DoubleType(), True),
    StructField("delivery_transport_mode", StringType(), True),
    StructField("transit_time_minutes", DoubleType(), True),
    StructField("food_arrival_temperature_celsius", DoubleType(), True),
    StructField("plate_waste_percentage", DoubleType(), True),
    StructField("student_attendance_rate_pct", DoubleType(), True),
    StructField("local_farmer_sourcing_pct", DoubleType(), True),
    StructField("total_meal_cost_idr", DoubleType(), True),
    StructField("estimated_calories_kcal", DoubleType(), True),
    StructField("estimated_protein_grams", DoubleType(), True),
    StructField("transit_cooling_rate_c_per_min", DoubleType(), True),
    StructField("spoilage_risk_index", DoubleType(), True),
    StructField("cost_to_nutrition_ratio", DoubleType(), True),
    StructField("local_economic_multiplier_score", DoubleType(), True),
    StructField("waste_adjusted_effective_cost_idr", DoubleType(), True),
    StructField("bgn_program_compliance_tier", StringType(), True),
    StructField("primary_food_waste_driver", StringType(), True),
    StructField("cot_nutrition_logistics_rationale", StringType(), True),
    StructField("confidence_score", DoubleType(), True),
])

PROVINCE_MAPPING_SCHEMA = StructType([
    StructField("kaggle_name", StringType(), True),
    StructField("geojson_name", StringType(), True),
    StructField("province_code", StringType(), True),
])

# Kolom yang dipakai pipeline (sisanya dibuang setelah dibaca).
CORE_COLUMNS = [
    "distribution_id",
    "province",
    "kitchen_daily_capacity_portions",
    "raw_ingredient_cost_per_portion_idr",
    "transit_time_minutes",
    "delivery_distance_km",
    "protein_type",
]

FEATURE_COLS = [
    "kitchen_daily_capacity_portions",
    "raw_ingredient_cost_per_portion_idr",
    "delivery_distance_km",
    "transit_time_minutes",
    "cost_per_km",
    "capacity_per_min",
]

# Urutan kolom CSV bersih (8 kolom, tanpa header) yang dikonsumsi batch & streaming.
CSV_COLS = [
    "distribution_id",
    "province",
    "distance_bin",
    "kitchen_daily_capacity_portions",
    "raw_ingredient_cost_per_portion_idr",
    "transit_time_minutes",
    "delivery_distance_km",
    "protein_type",
]


def get_mongo_db():
    """Return MongoDB database handle using MONGO_URI from environment."""
    client = MongoClient(os.environ["MONGO_URI"])
    return client[DB_NAME]


def blank_to_null(col_name: str):
    """Trim kolom string; string kosong dianggap null."""
    trimmed = F.trim(F.col(col_name))
    return F.when(trimmed == "", F.lit(None)).otherwise(trimmed)


def main():
    spark = SparkSession.builder.appName("MBG_ETL_PCA").getOrCreate()

    df_raw = (
        spark.read.csv(RAW_DATA_PATH, header=True, schema=MBG_SCHEMA, multiLine=True, escape='"')
        .select(*CORE_COLUMNS)
        .cache()
    )
    total_raw = df_raw.count()

    # --- Cleaning -------------------------------------------------------------------
    # Standardisasi: trim, string kosong -> null. Kapitalisasi nama provinsi dipertahankan
    # (mis. "DKI Jakarta") supaya cocok dengan kamus wilayah.
    df_std = (
        df_raw
        .withColumn("distribution_id", blank_to_null("distribution_id"))
        .withColumn("province", blank_to_null("province"))
        .withColumn("protein_type", blank_to_null("protein_type"))
    )

    null_counts = {c: df_std.filter(F.col(c).isNull()).count() for c in CORE_COLUMNS}

    # Skenario "Nilai Kosong": protein_type null/kosong -> flag + imputasi default.
    df_std = (
        df_std
        .withColumn("protein_type_imputed", F.col("protein_type").isNull())
        .withColumn("protein_type", F.coalesce(F.col("protein_type"), F.lit(DEFAULT_PROTEIN)))
    )
    protein_imputed_count = df_std.filter(F.col("protein_type_imputed")).count()

    # Skenario "Duplikasi": hapus baris dengan distribution_id yang sama.
    df_dedup = df_std.dropDuplicates(["distribution_id"])
    after_dedup = df_dedup.count()
    duplicates_removed = total_raw - after_dedup

    # Skenario "Di luar batas": jarak harus 0..100 km; kolom wajib tidak boleh null.
    reason = (
        F.when(F.col("distribution_id").isNull(), "missing_distribution_id")
        .when(F.col("province").isNull(), "missing_province")
        .when(F.col("kitchen_daily_capacity_portions").isNull(), "missing_capacity")
        .when(F.col("raw_ingredient_cost_per_portion_idr").isNull(), "missing_cost")
        .when(F.col("transit_time_minutes").isNull(), "missing_transit_time")
        .when(F.col("delivery_distance_km").isNull(), "missing_distance")
        .when(
            (F.col("delivery_distance_km") < 0.0) | (F.col("delivery_distance_km") > MAX_DISTANCE_KM),
            "distance_out_of_range",
        )
    )
    df_flagged = df_dedup.withColumn("reject_reason", reason)
    df_invalid = df_flagged.filter(F.col("reject_reason").isNotNull())
    df_valid = df_flagged.filter(F.col("reject_reason").isNull()).drop("reject_reason")

    # --- Augmentasi -------------------------------------------------------------------
    df_prov = spark.read.csv(
        PROVINCE_MAPPING_PATH, header=True, schema=PROVINCE_MAPPING_SCHEMA
    ).withColumn("kaggle_name", F.trim(F.col("kaggle_name")))

    df_aug = (
        df_valid
        .join(F.broadcast(df_prov), df_valid["province"] == df_prov["kaggle_name"], "left")
        .drop("kaggle_name")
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
        .withColumn(
            "distance_bin",
            F.when(F.col("delivery_distance_km") <= 5.0, F.lit("short"))
            .when(F.col("delivery_distance_km") <= 10.0, F.lit("medium"))
            .otherwise(F.lit("long")),
        )
        .cache()
    )

    # Cegah "silent drop": laporkan baris yang provinsinya tidak ada di kamus wilayah.
    unmapped_df = df_aug.filter(F.col("geojson_name").isNull())
    unmapped_rows = unmapped_df.count()
    unmapped_provinces = [r["province"] for r in unmapped_df.select("province").distinct().collect()]
    if unmapped_rows:
        print(f"[WARN] {unmapped_rows} baris tidak punya pemetaan provinsi: {unmapped_provinces}")

    # --- PCA (6 fitur -> StandardScaler -> PCA k=3), fit sekali lalu disimpan ---------
    assembler = VectorAssembler(inputCols=FEATURE_COLS, outputCol="features_raw")
    scaler = StandardScaler(
        inputCol="features_raw", outputCol="features_scaled", withMean=True, withStd=True
    )
    pca = PCA(k=3, inputCol="features_scaled", outputCol="pca_features")

    pca_model = Pipeline(stages=[assembler, scaler, pca]).fit(df_aug)
    pca_model.write().overwrite().save(PCA_MODEL_PATH)

    pca_stage = pca_model.stages[-1]
    explained = [float(x) for x in pca_stage.explainedVariance.toArray()]
    # pc: matriks (fitur x komponen); transpos agar tiap baris = satu komponen.
    loadings = [[float(v) for v in row] for row in pca_stage.pc.toArray().T.tolist()]
    print(f"[PCA] explained variance per PC={explained}, total={sum(explained):.4f}")

    df_pca = (
        pca_model.transform(df_aug)
        .withColumn("pca_arr", vector_to_array(F.col("pca_features")))
        .withColumn("pc1", F.col("pca_arr")[0])
        .withColumn("pc2", F.col("pca_arr")[1])
        .withColumn("pc3", F.col("pca_arr")[2])
        .drop("features_raw", "features_scaled", "pca_features", "pca_arr")
    )

    # --- Tulis ke HDFS -----------------------------------------------------------------
    df_pca.write.mode("overwrite").parquet(CLEAN_PARQUET_PATH)
    (
        df_pca.select(*CSV_COLS)
        .write.mode("overwrite")
        .option("header", "false")
        .csv(CLEAN_CSV_PATH)
    )

    # --- Tulis ke MongoDB Atlas --------------------------------------------------------
    db = get_mongo_db()
    now_iso = datetime.now(timezone.utc).isoformat()

    pca_docs = [row.asDict(recursive=True) for row in df_pca.collect()]
    db.pca_kitchens.delete_many({})
    if pca_docs:
        db.pca_kitchens.insert_many(pca_docs)
    db.pca_kitchens.create_index("province")

    invalid_docs = [row.asDict(recursive=True) for row in df_invalid.collect()]
    db.invalid_records.delete_many({})
    if invalid_docs:
        db.invalid_records.insert_many(invalid_docs)

    db.data_quality_log.insert_one({
        "layer": "etl",
        "ts": now_iso,
        "total_raw": total_raw,
        "after_dedup": after_dedup,
        "duplicates_removed": duplicates_removed,
        "valid_count": len(pca_docs),
        "invalid_count": len(invalid_docs),
        "null_counts": null_counts,
        "protein_type_imputed": protein_imputed_count,
        "unmapped_province_rows": unmapped_rows,
        "unmapped_provinces": unmapped_provinces,
        "pca_explained_variance": explained,
        "pca_explained_variance_total": sum(explained),
        "pca_loadings": {"features": FEATURE_COLS, "pc_rows": loadings},
    })

    spark.stop()


if __name__ == "__main__":
    main()
