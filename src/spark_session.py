import logging
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

logger = logging.getLogger(__name__)


def get_spark_session(app_name: str = "EcommerceLakehouse") -> SparkSession:
    """
    Creates and returns a SparkSession configured with Delta Lake
    and S3A (MinIO/Silo) support.
    """
    logger.info(f"Initializing SparkSession for {app_name}...")

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        # Delta Lake extensions
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # S3A (MinIO/Silo) configurations
        .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000")
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    )

    # Automatically include Delta Lake and Hadoop AWS packages
    extra_packages = [
        "org.apache.hadoop:hadoop-aws:3.3.4",
        "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    ]

    spark = configure_spark_with_delta_pip(
        builder, extra_packages=extra_packages
    ).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    logger.info("SparkSession initialized successfully.")
    return spark
