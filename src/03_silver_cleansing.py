import logging
from delta.tables import DeltaTable
from pyspark.sql.functions import (
    coalesce,
    col,
    current_timestamp,
    to_date,
    trim,
    upper,
)
from pyspark.sql.types import DoubleType
from spark_session import get_spark_session

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

BRONZE_TABLE_PATH = "s3a://lakehouse/bronze/orders"
SILVER_TABLE_PATH = "s3a://lakehouse/silver/orders"
QUARANTINE_TABLE_PATH = "s3a://lakehouse/quarantine/orders_invalid"


def cleanse_and_merge_silver():
    spark = get_spark_session("SilverCleansing")

    logger.info(f"Reading raw records from Bronze layer: {BRONZE_TABLE_PATH}...")
    bronze_df = spark.read.format("delta").load(BRONZE_TABLE_PATH)
    initial_count = bronze_df.count()
    logger.info(f"Total records read from Bronze: {initial_count}")

    # 1. Deduplicate based on order_id
    dedup_df = bronze_df.dropDuplicates(["order_id"])

    # 2. Cast types & standardize inconsistent date formats (YYYY-MM-DD and DD/MM/YYYY)
    standardized_df = (
        dedup_df.withColumn("order_id", trim(col("order_id")))
        .withColumn("customer_id", trim(col("customer_id")))
        .withColumn("category", trim(col("category")))
        .withColumn("status", upper(trim(col("status"))))
        .withColumn("amount", col("amount").cast(DoubleType()))
        .withColumn(
            "order_date",
            coalesce(
                to_date(col("order_date"), "yyyy-MM-dd"),
                to_date(col("order_date"), "dd/MM/yyyy"),
            ),
        )
        .withColumn("processed_timestamp", current_timestamp())
        .drop("ingestion_timestamp", "source_file")
    )

    # 3. Data Quality Rules: Separate valid records from invalid (quarantine) records
    valid_condition = (
        col("customer_id").isNotNull()
        & (col("customer_id") != "")
        & (col("amount") > 0)
        & col("order_date").isNotNull()
    )

    clean_df = standardized_df.filter(valid_condition)
    quarantine_df = standardized_df.filter(~valid_condition)

    clean_count = clean_df.count()
    quarantine_count = quarantine_df.count()
    logger.info(f"Valid records ready for Silver: {clean_count}")
    logger.info(f"Invalid records routed to Quarantine: {quarantine_count}")

    # Save invalid records to Quarantine Delta table for auditing
    if quarantine_count > 0:
        (
            quarantine_df.write.format("delta")
            .mode("overwrite")
            .save(QUARANTINE_TABLE_PATH)
        )
        logger.info(f"Quarantine records saved to {QUARANTINE_TABLE_PATH}")

    # 4. ACID MERGE (Upsert) into Silver Delta Table
    if DeltaTable.isDeltaTable(spark, SILVER_TABLE_PATH):
        logger.info("Silver Delta table exists. Performing ACID MERGE (Upsert)...")
        silver_table = DeltaTable.forPath(spark, SILVER_TABLE_PATH)

        (
            silver_table.alias("target")
            .merge(clean_df.alias("source"), "target.order_id = source.order_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        logger.info("ACID MERGE completed successfully.")
    else:
        logger.info(f"Creating new Silver Delta table at {SILVER_TABLE_PATH}...")
        (clean_df.write.format("delta").mode("overwrite").save(SILVER_TABLE_PATH))
        logger.info("Silver Delta table created successfully.")

    # Verify final Silver table count and show sample
    final_silver_df = spark.read.format("delta").load(SILVER_TABLE_PATH)
    logger.info(f"Final Silver table record count: {final_silver_df.count()}")
    final_silver_df.show(5, truncate=False)

    spark.stop()


if __name__ == "__main__":
    cleanse_and_merge_silver()
