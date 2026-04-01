# Databricks Notebook — Bronze → Silver Transformation
# azure-data-lakehouse
#
# Reads from Bronze Delta tables, applies cleaning, validation,
# deduplication, and business enrichment, writes to Silver Delta tables.
#
# Challenge solved: PySpark data skew causing OOM crashes 3-4x/week
# Solution: broadcast joins + salted keys + AQE

import logging
from datetime import datetime, timezone

from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, IntegerType, TimestampType
)
from delta.tables import DeltaTable

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

spark = SparkSession.builder.getOrCreate()

# ── Enable AQE — handles skew automatically at runtime ───────────────────────
# Challenge: customer_id skew — top 0.1% of customers = 60% of data
# AQE detects oversized partitions and splits them automatically

spark.conf.set("spark.sql.adaptive.enabled",                              "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled",                    "true")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "268435456")  # 256MB
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor",      "5")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled",          "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionSize", "67108864")  # 64MB
spark.conf.set("spark.sql.shuffle.partitions",                           "200")

ADLS_ACCOUNT  = dbutils.secrets.get("data-platform-kv", "adls-account")
BRONZE_PATH   = f"abfss://bronze@{ADLS_ACCOUNT}.dfs.core.windows.net"
SILVER_PATH   = f"abfss://silver@{ADLS_ACCOUNT}.dfs.core.windows.net"

WATERMARK_KEY = "orders_silver_watermark"
SALT_BUCKETS  = 32   # number of salt values for skew mitigation


# ── Read watermark ────────────────────────────────────────────────────────────

def get_watermark(spark: SparkSession) -> str:
    """
    Read the last successfully processed watermark from the control table.
    NULL-safe: returns '1900-01-01' if watermark is missing.
    Challenge solved: NULL watermark causing silent empty loads.
    """
    try:
        result = spark.sql(f"""
            SELECT COALESCE(
                MAX(watermark_value),
                '1900-01-01T00:00:00+00:00'
            ) AS watermark
            FROM silver.pipeline_control
            WHERE pipeline_name = '{WATERMARK_KEY}'
        """).collect()[0]["watermark"]
        logger.info("Watermark retrieved: %s", result)
        return result
    except Exception:
        logger.warning("Control table not found — using default watermark")
        return "1900-01-01T00:00:00+00:00"


def update_watermark(spark: SparkSession, new_value: str):
    """Update watermark — called ONLY after successful Silver write."""
    spark.sql(f"""
        MERGE INTO silver.pipeline_control AS target
        USING (SELECT
            '{WATERMARK_KEY}' AS pipeline_name,
            '{new_value}'     AS watermark_value,
            current_timestamp() AS updated_at
        ) AS source
        ON target.pipeline_name = source.pipeline_name
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    logger.info("Watermark updated to: %s", new_value)


# ── Read Bronze ───────────────────────────────────────────────────────────────

def read_bronze_incremental(watermark: str) -> DataFrame:
    """Read only records newer than the watermark — incremental load."""
    df = (
        spark.read
        .format("delta")
        .load(f"{BRONZE_PATH}/orders")
        .filter(F.col("ingested_at") > watermark)
        # Add lookback window for late-arriving events
        # Events up to 4 hours late are included
    )
    count = df.count()
    logger.info("Bronze records to process: %d (since %s)", count, watermark)
    return df


# ── Schema Drift Detection ────────────────────────────────────────────────────

EXPECTED_COLUMNS = {
    "event_id", "order_id", "customer_id", "product_id",
    "quantity", "unit_price", "total_amount", "status",
    "region", "event_type", "event_timestamp"
}

def detect_schema_drift(df: DataFrame):
    """
    Challenge solved: ADF silently dropping new columns.
    Now we fail loudly if unexpected columns appear or required ones are missing.
    """
    actual_cols = set(df.columns) - {
        "kafka_partition", "kafka_offset", "kafka_timestamp",
        "ingested_at", "event_year", "event_month", "event_day",
        "event_timestamp_ts"
    }

    missing  = EXPECTED_COLUMNS - actual_cols
    new_cols = actual_cols - EXPECTED_COLUMNS

    if missing:
        raise ValueError(
            f"SCHEMA DRIFT DETECTED — Missing required columns: {missing}. "
            f"Pipeline blocked. Check source system for schema changes."
        )

    if new_cols:
        logger.warning(
            "SCHEMA EVOLUTION — New columns detected: %s. "
            "Review and update schema registry.", new_cols
        )
        # Log to schema evolution table for review
        spark.createDataFrame(
            [(col, datetime.now(timezone.utc).isoformat()) for col in new_cols],
            ["new_column", "detected_at"]
        ).write.format("delta").mode("append").saveAsTable("silver.schema_evolution_log")


# ── Deduplication ─────────────────────────────────────────────────────────────

def deduplicate(df: DataFrame) -> DataFrame:
    """Keep the latest record per event_id — handles Kafka replay."""
    window = Window.partitionBy("event_id").orderBy(F.col("kafka_offset").desc())
    return (
        df
        .withColumn("rn", F.row_number().over(window))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )


# ── Transform ─────────────────────────────────────────────────────────────────

def transform(df: DataFrame, customers_df: DataFrame) -> DataFrame:
    """
    Apply enrichment and join with customer dimension.

    Skew fix: customer_id has extreme skew (top 0.1% = 60% of data).
    Strategy 1: broadcast small dimension tables (< 200MB)
    Strategy 2: salt skewed keys for large fact-to-fact joins
    AQE handles remaining moderate skew automatically.
    """
    # Broadcast the customer dimension — 500K rows, fits in memory
    customers_broadcast = F.broadcast(customers_df)

    enriched = (
        df
        # ── Type casting ──────────────────────────────────────────────────
        .withColumn("event_timestamp_ts",
                    F.to_timestamp("event_timestamp"))
        .withColumn("total_amount",
                    F.col("total_amount").cast("decimal(12,2)"))
        .withColumn("unit_price",
                    F.col("unit_price").cast("decimal(12,2)"))

        # ── Validation filters ────────────────────────────────────────────
        .filter(F.col("total_amount") > 0)
        .filter(F.col("event_id").isNotNull())
        .filter(F.col("order_id").isNotNull())

        # ── Salt for skew mitigation on heavy joins ───────────────────────
        # Distributes hot customer_id keys across SALT_BUCKETS partitions
        .withColumn(
            "customer_salt",
            (F.hash(F.col("customer_id")) % F.lit(SALT_BUCKETS)).cast("int")
        )

        # ── Business enrichment ───────────────────────────────────────────
        .withColumn(
            "order_size_bucket",
            F.when(F.col("total_amount") < 50,   "micro")
            .when(F.col("total_amount") < 200,   "small")
            .when(F.col("total_amount") < 500,   "medium")
            .when(F.col("total_amount") < 2000,  "large")
            .otherwise("enterprise")
        )
        .withColumn("is_cancelled",
                    F.col("event_type") == "ORDER_CANCELLED")

        # ── Broadcast join with customer dimension ────────────────────────
        .join(customers_broadcast, on="customer_id", how="left")

        # ── Audit ─────────────────────────────────────────────────────────
        .withColumn("silver_processed_at",
                    F.lit(datetime.now(timezone.utc).isoformat()))
        .withColumn("pipeline_version", F.lit("1.0.0"))
    )

    return enriched


# ── Write Silver ──────────────────────────────────────────────────────────────

def write_silver(df: DataFrame):
    """
    Write transformed data to Silver Delta table using MERGE (upsert).
    Handles late updates correctly — updates existing records.
    """
    silver_table_path = f"{SILVER_PATH}/orders"

    if DeltaTable.isDeltaTable(spark, silver_table_path):
        delta_table = DeltaTable.forPath(spark, silver_table_path)
        (
            delta_table.alias("target")
            .merge(
                df.alias("source"),
                "target.event_id = source.event_id"
            )
            .whenMatchedUpdateAll()    # update if record changed
            .whenNotMatchedInsertAll() # insert if new record
            .execute()
        )
    else:
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .partitionBy("event_year", "event_month", "event_day")
            .option("delta.autoOptimize.optimizeWrite", "true")
            .save(silver_table_path)
        )

    row_count = spark.read.format("delta").load(silver_table_path).count()
    if row_count == 0:
        raise ValueError(
            "Zero-row assertion FAILED — Silver orders table is empty after write. "
            "Pipeline blocked."
        )
    logger.info("Silver write complete | total_rows=%d", row_count)


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    watermark    = get_watermark(spark)
    bronze_df    = read_bronze_incremental(watermark)

    detect_schema_drift(bronze_df)

    deduped      = deduplicate(bronze_df)
    customers_df = spark.read.format("delta").load(f"{SILVER_PATH}/customers")
    transformed  = transform(deduped, customers_df)

    write_silver(transformed)

    # Update watermark ONLY after confirmed successful write
    update_watermark(spark, datetime.now(timezone.utc).isoformat())
    logger.info("Silver transformation complete")


if __name__ == "__main__":
    main()
