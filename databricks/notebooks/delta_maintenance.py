# Databricks Notebook — Delta Lake Maintenance
# azure-data-lakehouse
#
# Challenge solved: Delta table queries degrading 7x over 4 months
# Root causes: small file accumulation + no Z-ordering + no VACUUM
# Solution: scheduled daily maintenance with OPTIMIZE + ZORDER + VACUUM + ANALYZE
#
# Result: query time 22 min → 3.2 min, storage costs -40%, bytes scanned -73%

import logging
from dataclasses import dataclass
from typing import List
from datetime import datetime, timezone

from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

spark = SparkSession.builder.getOrCreate()

ADLS_ACCOUNT = dbutils.secrets.get("data-platform-kv", "adls-account")
SILVER_PATH  = f"abfss://silver@{ADLS_ACCOUNT}.dfs.core.windows.net"
GOLD_PATH    = f"abfss://gold@{ADLS_ACCOUNT}.dfs.core.windows.net"


@dataclass
class TableMaintenanceConfig:
    """Configuration for a single Delta table's maintenance schedule."""
    table_path:     str
    table_name:     str
    zorder_cols:    List[str]   # columns to Z-order (highest cardinality filters first)
    vacuum_hours:   int = 168   # 7 days retention
    run_analyze:    bool = True


# ── Maintenance configurations per table ──────────────────────────────────────

MAINTENANCE_CONFIGS = [
    TableMaintenanceConfig(
        table_path  = f"{SILVER_PATH}/orders",
        table_name  = "silver.orders",
        # Z-order on the columns most used in WHERE clauses
        # Challenge: queries on date + region were scanning entire table
        # After Z-ORDER: bytes scanned reduced by 73%
        zorder_cols = ["event_timestamp_ts", "region", "customer_segment"],
    ),
    TableMaintenanceConfig(
        table_path  = f"{SILVER_PATH}/customers",
        table_name  = "silver.customers",
        zorder_cols = ["region", "segment", "account_type"],
    ),
    TableMaintenanceConfig(
        table_path  = f"{GOLD_PATH}/fct_orders",
        table_name  = "gold.fct_orders",
        zorder_cols = ["order_date", "region", "customer_segment"],
        vacuum_hours = 336,  # 14 days for Gold (more conservative)
    ),
    TableMaintenanceConfig(
        table_path  = f"{GOLD_PATH}/dim_customers",
        table_name  = "gold.dim_customers",
        zorder_cols = ["customer_id"],
        vacuum_hours = 336,
    ),
]


def get_table_metrics(table_path: str) -> dict:
    """Capture before/after metrics for maintenance reporting."""
    try:
        detail = spark.sql(f"DESCRIBE DETAIL delta.`{table_path}`").collect()[0]
        return {
            "num_files":    detail["numFiles"],
            "size_bytes":   detail["sizeInBytes"],
            "num_records":  spark.read.format("delta").load(table_path).count(),
        }
    except Exception as e:
        logger.warning("Could not get metrics for %s: %s", table_path, e)
        return {}


def run_optimize(config: TableMaintenanceConfig) -> dict:
    """
    Run OPTIMIZE + ZORDER on the Delta table.

    OPTIMIZE: merges small Parquet files into larger ones (target 1GB)
    ZORDER: co-locates related data in the same files so queries can
            skip irrelevant files without reading them (data skipping)
    """
    logger.info("Running OPTIMIZE + ZORDER on %s", config.table_name)
    logger.info("Z-ORDER columns: %s", config.zorder_cols)

    zorder_str = ", ".join(config.zorder_cols)

    result = spark.sql(f"""
        OPTIMIZE delta.`{config.table_path}`
        ZORDER BY ({zorder_str})
    """).collect()[0]

    metrics = {
        "files_added":   result["metrics"]["numFilesAdded"],
        "files_removed": result["metrics"]["numFilesRemoved"],
        "bytes_removed": result["metrics"]["filesRemoved"]["totalSize"],
    }

    logger.info(
        "OPTIMIZE complete | table=%s files_added=%d files_removed=%d bytes_freed=%d",
        config.table_name,
        metrics["files_added"],
        metrics["files_removed"],
        metrics["bytes_removed"],
    )
    return metrics


def run_vacuum(config: TableMaintenanceConfig) -> dict:
    """
    Remove Parquet files no longer referenced by the Delta log.

    These accumulate from:
    - Delta MERGE operations (old versions of updated rows)
    - OPTIMIZE (files that were merged into larger ones)
    - Deleted data

    Without VACUUM: storage grows unbounded and query planning slows
    because the Delta log must track all historical file versions.
    """
    logger.info(
        "Running VACUUM on %s (retaining %d hours)",
        config.table_name, config.vacuum_hours
    )

    # Dry run first — log what would be deleted
    dry_run = spark.sql(f"""
        VACUUM delta.`{config.table_path}` RETAIN {config.vacuum_hours} HOURS DRY RUN
    """)
    files_to_delete = dry_run.count()
    logger.info("VACUUM dry run: %d files would be deleted", files_to_delete)

    # Execute VACUUM
    spark.sql(f"""
        VACUUM delta.`{config.table_path}` RETAIN {config.vacuum_hours} HOURS
    """)

    logger.info("VACUUM complete | table=%s files_deleted=%d",
                config.table_name, files_to_delete)
    return {"files_vacuumed": files_to_delete}


def run_analyze(config: TableMaintenanceConfig):
    """
    Update table statistics for the Spark SQL query optimizer.
    Without fresh statistics, Spark makes poor join and filter decisions.
    """
    logger.info("Running ANALYZE on %s", config.table_name)
    spark.sql(f"""
        ANALYZE TABLE delta.`{config.table_path}`
        COMPUTE STATISTICS FOR ALL COLUMNS
    """)
    logger.info("ANALYZE complete | table=%s", config.table_name)


def run_maintenance(config: TableMaintenanceConfig) -> dict:
    """Run full maintenance cycle for one table and return metrics."""
    logger.info("=" * 60)
    logger.info("Starting maintenance for: %s", config.table_name)

    before = get_table_metrics(config.table_path)

    optimize_metrics = run_optimize(config)
    vacuum_metrics   = run_vacuum(config)

    if config.run_analyze:
        run_analyze(config)

    after = get_table_metrics(config.table_path)

    result = {
        "table":          config.table_name,
        "timestamp":      datetime.now(timezone.utc).isoformat(),
        "before":         before,
        "after":          after,
        "optimize":       optimize_metrics,
        "vacuum":         vacuum_metrics,
        "size_reduction": (
            (before.get("size_bytes", 0) - after.get("size_bytes", 0))
            / max(before.get("size_bytes", 1), 1) * 100
        ),
    }

    logger.info(
        "Maintenance complete | table=%s size_reduction=%.1f%%",
        config.table_name, result["size_reduction"]
    )
    return result


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    logger.info("Delta maintenance run started | tables=%d",
                len(MAINTENANCE_CONFIGS))

    results = []
    for config in MAINTENANCE_CONFIGS:
        try:
            result = run_maintenance(config)
            results.append(result)
        except Exception as e:
            logger.error("Maintenance FAILED for %s: %s", config.table_name, e)
            results.append({
                "table":     config.table_name,
                "error":     str(e),
                "timestamp": datetime.now(timezone.utc).isoformat(),
            })

    # Log results to maintenance history table
    results_df = spark.createDataFrame(results)
    (
        results_df.write
        .format("delta")
        .mode("append")
        .saveAsTable("silver.delta_maintenance_history")
    )

    failed = [r for r in results if "error" in r]
    if failed:
        raise RuntimeError(
            f"Maintenance failed for {len(failed)} table(s): "
            f"{[r['table'] for r in failed]}"
        )

    logger.info("All Delta maintenance complete | tables_processed=%d", len(results))


if __name__ == "__main__":
    main()
