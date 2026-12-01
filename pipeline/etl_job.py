"""ETL & PCA Spark job for MBG processing."""

import os
from datetime import datetime, timezone

from dotenv import load_dotenv
from pymongo import MongoClient
from pyspark.ml import Pipeline
from pyspark.ml.feature import PCA, StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

load_dotenv()

MBG_SCHEMA = StructType([
    StructField("distribution_id", StringType(), True),
    StructField("province", StringType(), True),
    StructField("kitchen_daily_capacity_portions", IntegerType(), True),
    StructField("raw_ingredient_cost_per_portion_idr", DoubleType(), True),
    StructField("transit_time_minutes", DoubleType(), True),
    StructField("delivery_distance_km", DoubleType(), True),
    StructField("protein_type", StringType(), True),
])

PROVINCE_MAPPING_SCHEMA = StructType([
    StructField("kaggle_name", StringType(), True),
    StructField("geojson_name", StringType(), True),
    StructField("province_code", StringType(), True),
])

RAW_DATA_PATH = "data/raw/mbg.csv"
PROVINCE_MAPPING_PATH = "data/raw/province_mapping.csv"
CLEAN_PARQUET_PATH = "hdfs:///clean/cleaned.parquet"
CLEAN_CSV_PATH = "hdfs:///clean/cleaned.csv"
PCA_MODEL_PATH = "hdfs:///models/pca_pipeline"
DB_NAME = "mbg"


def get_mongo_db():
    """Return MongoDB database handle using MONGO_URI from environment."""
    mongo_uri = os.environ["MONGO_URI"]
    client = MongoClient(mongo_uri)
    return client[DB_NAME]


def main():
    spark = (
        SparkSession.builder
        .appName("MBG_ETL_PCA")
        .getOrCreate()
    )

    df_raw = spark.read.csv(RAW_DATA_PATH, header=True, schema=MBG_SCHEMA)
    total_raw = df_raw.count()

    # Track null counts per column for data_quality_log
    null_counts = {
        col_name: df_raw.filter(F.col(col_name).isNull()).count()
        for col_name in df_raw.columns
    }

    # Standardize categoricals and drop duplicate distribution_id
    df_std = (
        df_raw
        .withColumn("distribution_id", F.trim(F.col("distribution_id")))
        .withColumn("province", F.initcap(F.trim(F.col("province"))))
        .withColumn("protein_type", F.initcap(F.trim(F.col("protein_type"))))
        .dropDuplicates(["distribution_id"])
    )
    after_dedup = df_std.count()

    # Validate delivery_distance_km in [0, 100] and non-null required fields
    valid_cond = (
        F.col("distribution_id").isNotNull()
        & F.col("province").isNotNull()
        & F.col("kitchen_daily_capacity_portions").isNotNull()
        & F.col("raw_ingredient_cost_per_portion_idr").isNotNull()
        & F.col("transit_time_minutes").isNotNull()
        & F.col("delivery_distance_km").isNotNull()
        & (F.col("delivery_distance_km") >= 0.0)
        & (F.col("delivery_distance_km") <= 100.0)
    )

    df_invalid = df_std.filter(~valid_cond)
    df_valid = df_std.filter(valid_cond)

    # Augment: join province_mapping.csv
    df_prov = spark.read.csv(
        PROVINCE_MAPPING_PATH, header=True, schema=PROVINCE_MAPPING_SCHEMA
    ).withColumn("kaggle_name", F.initcap(F.trim(F.col("kaggle_name"))))

    df_aug = (
        df_valid
        .join(df_prov, df_valid["province"] == df_prov["kaggle_name"], "left")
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
    )

    # PCA Pipeline (6 features -> StandardScaler -> PCA k=3)
    feature_cols = [
        "kitchen_daily_capacity_portions",
        "raw_ingredient_cost_per_portion_idr",
        "delivery_distance_km",
        "transit_time_minutes",
        "cost_per_km",
        "capacity_per_min",
    ]
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features_raw")
    scaler = StandardScaler(
        inputCol="features_raw", outputCol="features_scaled", withMean=True, withStd=True
    )
    pca = PCA(k=3, inputCol="features_scaled", outputCol="pca_features")

    pipeline = Pipeline(stages=[assembler, scaler, pca])
    pca_model = pipeline.fit(df_aug)
    pca_model.write().overwrite().save(PCA_MODEL_PATH)

    df_pca = (
        pca_model.transform(df_aug)
        .withColumn("pca_arr", vector_to_array(F.col("pca_features")))
        .withColumn("pc1", F.col("pca_arr")[0])
        .withColumn("pc2", F.col("pca_arr")[1])
        .withColumn("pc3", F.col("pca_arr")[2])
        .drop("features_raw", "features_scaled", "pca_features", "pca_arr")
    )

    # Write cleaned parquet & 8-column headerless CSV to HDFS
    df_pca.write.mode("overwrite").parquet(CLEAN_PARQUET_PATH)

    csv_cols = [
        "distribution_id",
        "province",
        "distance_bin",
        "kitchen_daily_capacity_portions",
        "raw_ingredient_cost_per_portion_idr",
        "transit_time_minutes",
        "delivery_distance_km",
        "protein_type",
    ]
    df_pca.select(*csv_cols).write.mode("overwrite").option("header", "false").csv(CLEAN_CSV_PATH)

    # Write to MongoDB Atlas
    db = get_mongo_db()
    now_iso = datetime.now(timezone.utc).isoformat()

    pca_docs = [row.asDict(recursive=True) for row in df_pca.collect()]
    if pca_docs:
        db.pca_kitchens.delete_many({})
        db.pca_kitchens.insert_many(pca_docs)

    invalid_docs = [row.asDict(recursive=True) for row in df_invalid.collect()]
    if invalid_docs:
        db.invalid_records.delete_many({})
        db.invalid_records.insert_many(invalid_docs)

    db.data_quality_log.insert_one({
        "layer": "etl",
        "ts": now_iso,
        "total_raw": total_raw,
        "after_dedup": after_dedup,
        "valid_count": len(pca_docs),
        "invalid_count": len(invalid_docs),
        "null_counts": null_counts,
    })

    spark.stop()


if __name__ == "__main__":
    main()
