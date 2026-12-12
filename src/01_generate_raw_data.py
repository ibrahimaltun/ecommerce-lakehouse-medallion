import io
import logging
import random
from datetime import datetime, timedelta
import boto3
import pandas as pd
from faker import Faker

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

MINIO_ENDPOINT = "http://localhost:9000"
ACCESS_KEY = "admin"
SECRET_KEY = "password123"
BUCKET_NAME = "lakehouse"

fake = Faker()
Faker.seed(42)
random.seed(42)


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
    )


def generate_dirty_orders(num_records: int = 1000) -> pd.DataFrame:
    logger.info(f"Generating {num_records} synthetic e-commerce order records...")

    categories = ["Electronics", "Clothing", "Home & Kitchen", "Books", "Sports"]
    statuses = ["COMPLETED", "CANCELLED", "RETURNED", "PENDING"]
    records = []

    for i in range(1, num_records + 1):
        order_id = f"ORD-{10000 + i}"
        customer_id = (
            f"CUST-{random.randint(100, 500)}" if random.random() > 0.05 else None
        )
        category = random.choice(categories)
        amount = round(random.uniform(15.0, 1500.0), 2)

        # Introduce dirty data: negative amounts
        if random.random() < 0.03:
            amount = -amount

        # Introduce dirty data: inconsistent date formats
        base_date = datetime(2026, 11, 1) + timedelta(days=random.randint(0, 40))
        if random.random() < 0.2:
            order_date = base_date.strftime("%d/%m/%Y")
        else:
            order_date = base_date.strftime("%Y-%m-%d")

        records.append(
            {
                "order_id": order_id,
                "customer_id": customer_id,
                "category": category,
                "amount": amount,
                "status": random.choice(statuses),
                "order_date": order_date,
            }
        )

    df = pd.DataFrame(records)

    # Introduce dirty data: duplicate records
    duplicates = df.sample(frac=0.05, random_state=42)
    df = pd.concat([df, duplicates], ignore_index=True)

    logger.info(f"Total records generated (including duplicates): {len(df)}")
    return df


def upload_to_minio(df: pd.DataFrame, object_key: str):
    s3 = get_s3_client()
    csv_buffer = io.StringIO()
    df.to_csv(csv_buffer, index=False)

    s3.put_object(Bucket=BUCKET_NAME, Key=object_key, Body=csv_buffer.getvalue())
    logger.info(f"Uploaded raw data to s3://{BUCKET_NAME}/{object_key}")


if __name__ == "__main__":
    raw_df = generate_dirty_orders(1000)
    upload_to_minio(raw_df, "landing/orders_raw.csv")
