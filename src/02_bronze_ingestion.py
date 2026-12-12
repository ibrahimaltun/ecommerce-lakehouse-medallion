import logging
from pyspark.sql.functions import current_timestamp, lit
from spark_session import get_spark_session

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

RAW_DATA_PATH = "s3a://lakehouse/landing/orders_raw.csv"
BRONZE_TABLE_PATH = "s3a://lakehouse/bronze/orders"


def ingest_to_bronze():
    spark = get_spark_session("BronzeIngestion")

    logger.info(f"Reading raw CSV data from {RAW_DATA_PATH}...")
    raw_df = (
        spark.read.option("header", "true")
        .option("inferSchema", "false")  # Keep all fields as raw strings in Bronze
        .csv(RAW_DATA_PATH)
    )

    # Add audit/metadata columns
    bronze_df = raw_df.withColumn(
        "ingestion_timestamp", current_timestamp()
    ).withColumn("source_file", lit(RAW_DATA_PATH))

    logger.info(
        f"Writing {bronze_df.count()} records to Bronze Delta table at {BRONZE_TABLE_PATH}..."
    )
    (bronze_df.write.format("delta").mode("overwrite").save(BRONZE_TABLE_PATH))

    logger.info("Bronze ingestion completed successfully.")

    # Preview sample records
    bronze_df.show(5, truncate=False)
    spark.stop()


if __name__ == "__main__":
    ingest_to_bronze()
