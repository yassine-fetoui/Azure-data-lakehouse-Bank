# Databricks Notebook — Bronze Streaming Ingestion
# azure-data-lakehouse
#
# Consumes real-time events from Azure Event Hubs (Kafka endpoint)
# and lands them in ADLS Gen2 Bronze zone as Delta tables.
#
# Challenge addressed:
# - Late-arriving events corrupting aggregations
# - Small file accumulation from micro-batches
# Solution:
# - Watermarking with 4-hour tolerance for late events
# - Trigger.AvailableNow with maxFilesPerTrigger to control batch size

import logging
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, IntegerType, TimestampType, LongType
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

spark = SparkSession.builder.getOrCreate()

# ── Configuration ─────────────────────────────────────────────────────────────

EVENTHUBS_NAMESPACE  = dbutils.secrets.get("data-platform-kv", "eventhubs-namespace")
EVENTHUBS_CONN_STR   = dbutils.secrets.get("data-platform-kv", "eventhubs-conn-str")
TOPIC                = "orders"
CONSUMER_GROUP       = "$Default"
ADLS_BRONZE_PATH     = f"abfss://bronze@{dbutils.secrets.get('data-platform-kv', 'adls-account')}.dfs.core.windows.net"
CHECKPOINT_PATH      = f"{ADLS_BRONZE_PATH}/checkpoints/orders_streaming"
OUTPUT_PATH          = f"{ADLS_BRONZE_PATH}/orders"

# Event Hubs Kafka-compatible configuration
KAFKA_CONFIG = {
    "kafka.bootstrap.servers":            f"{EVENTHUBS_NAMESPACE}.servicebus.windows.net:9093",
    "subscribe":                           TOPIC,
    "kafka.security.protocol":            "SASL_SSL",
    "kafka.sasl.mechanism":               "PLAIN",
    "kafka.sasl.jaas.config":             f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="$ConnectionString" password="{EVENTHUBS_CONN_STR}";',
    "kafka.request.timeout.ms":           "60000",
    "kafka.session.timeout.ms":           "30000",
    "startingOffsets":                    "latest",
    "maxOffsetsPerTrigger":               "100000",   # control micro-batch size
    "failOnDataLoss":                     "false",
}

# ── Schema ────────────────────────────────────────────────────────────────────

ORDER_SCHEMA = StructType([
    StructField("event_id",        StringType(),    False),
    StructField("order_id",        StringType(),    False),
    StructField("customer_id",     StringType(),    False),
    StructField("product_id",      StringType(),    True),
    StructField("quantity",        IntegerType(),   True),
    StructField("unit_price",      DoubleType(),    True),
    StructField("total_amount",    DoubleType(),    True),
    StructField("status",          StringType(),    True),
    StructField("region",          StringType(),    True),
    StructField("event_type",      StringType(),    True),
    StructField("event_timestamp", StringType(),    True),
])


def process_batch(batch_df, batch_id):
    """
    Process each micro-batch:
    1. Deserialise JSON payload from Kafka value
    2. Add ingestion metadata
    3. Write to Bronze Delta table with MERGE for idempotency
    """
    if batch_df.isEmpty():
        logger.info("Batch %d: empty — skipping", batch_id)
        return

    # Parse JSON payload from Kafka value bytes
    parsed = (
        batch_df
        .select(
            F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("data"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .select(
            "data.*",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
        )
        .withColumn("event_timestamp_ts",
                    F.to_timestamp(F.col("event_timestamp")))
        # Partition columns for efficient pruning
        .withColumn("event_year",  F.year("event_timestamp_ts"))
        .withColumn("event_month", F.month("event_timestamp_ts"))
        .withColumn("event_day",   F.dayofmonth("event_timestamp_ts"))
        .withColumn("ingested_at",
                    F.lit(datetime.now(timezone.utc).isoformat()))
    )

    # Filter nulls on required fields
    valid = parsed.filter(
        F.col("event_id").isNotNull() &
        F.col("order_id").isNotNull()
    )

    invalid_count = parsed.count() - valid.count()
    if invalid_count > 0:
        logger.warning("Batch %d: dropped %d invalid records", batch_id, invalid_count)

    # Write to Bronze with MERGE for idempotency
    # event_id is the idempotency key — replayed events are ignored
    from delta.tables import DeltaTable

    if DeltaTable.isDeltaTable(spark, OUTPUT_PATH):
        delta_table = DeltaTable.forPath(spark, OUTPUT_PATH)
        (
            delta_table.alias("target")
            .merge(
                valid.alias("source"),
                "target.event_id = source.event_id"
            )
            .whenNotMatchedInsertAll()   # insert only if event_id not seen before
            .execute()
        )
    else:
        # First run — create the Delta table with partitioning
        (
            valid
            .write
            .format("delta")
            .mode("overwrite")
            .partitionBy("event_year", "event_month", "event_day")
            .option("delta.autoOptimize.optimizeWrite", "true")   # reduce small files
            .option("delta.autoOptimize.autoCompact",  "true")    # auto-compaction
            .save(OUTPUT_PATH)
        )

    logger.info("Batch %d: wrote %d records to Bronze", batch_id, valid.count())


# ── Streaming Query ───────────────────────────────────────────────────────────

stream = (
    spark.readStream
    .format("kafka")
    .options(**KAFKA_CONFIG)
    .load()
)

# Watermark: tolerate events arriving up to 4 hours late
# This handles payment gateway delays and mobile connectivity issues
watermarked = stream.withWatermark("timestamp", "4 hours")

query = (
    watermarked
    .writeStream
    .foreachBatch(process_batch)
    .option("checkpointLocation", CHECKPOINT_PATH)
    # AvailableNow: process all available data then stop
    # Use Trigger.ProcessingTime("10 minutes") for continuous streaming
    .trigger(availableNow=True)
    .start()
)

query.awaitTermination()
logger.info("Streaming ingestion complete")
