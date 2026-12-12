import logging
from delta.tables import DeltaTable
from pyspark.sql.functions import (
    avg,
    col,
    count,
    current_timestamp,
    round,
    sum,
    when,
)
from spark_session import get_spark_session

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

SILVER_TABLE_PATH = "s3a://lakehouse/silver/orders"
GOLD_DAILY_REVENUE_PATH = "s3a://lakehouse/gold/daily_revenue"
GOLD_CATEGORY_PERF_PATH = "s3a://lakehouse/gold/category_performance"


def build_gold_tables():
    spark = get_spark_session("GoldAggregation")

    logger.info(f"Reading clean records from Silver layer: {SILVER_TABLE_PATH}...")
    silver_df = spark.read.format("delta").load(SILVER_TABLE_PATH)

    # 1. Gold Table 1: Daily Revenue KPIs (Completed Orders Only)
    logger.info("Building Gold table: daily_revenue...")
    daily_revenue_df = (
        silver_df.filter(col("status") == "COMPLETED")
        .groupBy("order_date")
        .agg(
            count("order_id").alias("total_orders"),
            round(sum("amount"), 2).alias("total_revenue"),
            round(avg("amount"), 2).alias("average_order_value"),
        )
        .withColumn("updated_at", current_timestamp())
        .orderBy("order_date")
    )

    (
        daily_revenue_df.write.format("delta")
        .mode("overwrite")
        .save(GOLD_DAILY_REVENUE_PATH)
    )
    logger.info(f"Saved daily_revenue to {GOLD_DAILY_REVENUE_PATH}")
    daily_revenue_df.show(5, truncate=False)

    # 2. Gold Table 2: Category Performance & Cancellation Metrics
    logger.info("Building Gold table: category_performance...")
    category_perf_df = (
        silver_df.groupBy("category")
        .agg(
            count("order_id").alias("total_orders"),
            sum(when(col("status") == "COMPLETED", 1).otherwise(0)).alias(
                "completed_orders"
            ),
            sum(
                when(col("status").isin("CANCELLED", "RETURNED"), 1).otherwise(0)
            ).alias("cancelled_or_returned"),
            round(
                sum(when(col("status") == "COMPLETED", col("amount")).otherwise(0.0)), 2
            ).alias("net_revenue"),
        )
        .withColumn("updated_at", current_timestamp())
        .orderBy(col("net_revenue").desc())
    )

    (
        category_perf_df.write.format("delta")
        .mode("overwrite")
        .save(GOLD_CATEGORY_PERF_PATH)
    )
    logger.info(f"Saved category_performance to {GOLD_CATEGORY_PERF_PATH}")
    category_perf_df.show(truncate=False)

    # 3. Demonstrate Delta Lake Time Travel / Audit History on Silver Table
    logger.info("Inspecting Delta Lake Version History (Time Travel) for Silver table:")
    silver_delta = DeltaTable.forPath(spark, SILVER_TABLE_PATH)
    silver_delta.history().select(
        "version", "timestamp", "operation", "operationMetrics"
    ).show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    build_gold_tables()
