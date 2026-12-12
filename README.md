# E-Commerce Data Lakehouse (Medallion Architecture)

An end-to-end, local Data Lakehouse project built with open-source, industry-standard tools. This project demonstrates how raw, dirty e-commerce data is ingested, cleaned, and transformed into business-ready tables using the **Medallion Architecture (Bronze, Silver, Gold)** with ACID guarantees.

---

## Architecture & Data Flow

The pipeline follows a 3-layer Medallion Architecture on **MinIO/Silo** (S3-compatible object storage):

```text
[01_generate_raw_data.py] ---> (MinIO/Silo - Landing Zone: CSV)
                                         │
                                         ▼
                             [02_bronze_ingestion.py]
                                         │
                                         ▼
                     (Bronze Layer: Raw Delta Table + Metadata)
                                         │
                                         ▼
                             [03_silver_cleansing.py]
                                         │
                                         ▼
                 (Silver Layer: Cleaned, Deduplicated, ACID Merge)
                                         │
                                         ▼
                             [04_gold_aggregation.py]
                                         │
                                         ▼
                     (Gold Layer: Business KPIs & BI Ready Tables)
```

* **Landing Zone (MinIO/Silo):** Stores raw CSV files containing simulated real-world data issues (duplicates, inconsistent date formats, null values, negative prices).
* **Bronze Layer:** Stores raw data as-is in Delta format on MinIO/Silo with audit columns (`ingestion_timestamp`, `source_file`).
* **Silver Layer:** Cleanses, standardizes, and deduplicates records using Delta Lake ACID `MERGE` (Upsert) operations.
* **Gold Layer:** Aggregates clean data into business-level KPI tables ready for BI tools (e.g., Power BI, Tableau).

---

## Tech Stack

* **Object Storage:** MinIO / Silo (S3-compatible storage running on Docker)
* **Compute Engine:** Apache Spark (`PySpark`)
* **Table Format (ACID & Time Travel):** Delta Lake (`delta-spark`)
* **Data Generation & Storage Client:** Python (`Faker`, `Pandas`, `Boto3`)

---

## Project Structure

```text
ecommerce-lakehouse-medallion/
├── docker-compose.yaml          # Local MinIO/Silo object storage setup
├── requirements.txt             # Python dependencies
├── README.md                    # Project documentation
└── src/
    ├── spark_session.py         # Shared SparkSession config for Delta Lake & MinIO/Silo
    ├── 01_generate_raw_data.py  # Generates synthetic dirty e-commerce data
    ├── 02_bronze_ingestion.py   # Ingests raw CSV into Bronze Delta table
    ├── 03_silver_cleansing.py   # Cleanses and deduplicates data (Coming Next)
    └── 04_gold_aggregation.py   # Creates aggregated KPI tables (Coming Next)
```

---

## Prerequisites & Setup

### 1. Prerequisites
* **Docker & Docker Compose**
* **Python 3.10+**
* **Java 11 or 17** (Required for Apache Spark)

### 2. Start Local Object Storage (MinIO/Silo)
Start the MinIO/Silo container using Docker Compose:
```bash
docker compose up -d
```
1. Open your browser and go to `http://localhost:9001`
2. Log in with Username: `admin` and Password: `password123`
3. Create a new bucket named **`lakehouse`**

### 3. Create Virtual Environment & Install Dependencies
Create and activate a Python virtual environment (`venv`), then install the required packages:

```bash
# Create virtual environment
python -m venv venv

# Activate virtual environment
# On Linux/macOS:
source venv/bin/activate
# On Windows:
venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

**`requirements.txt` contents:**
* `pyspark==3.5.3`
* `delta-spark==3.2.1`
* `faker==30.8.2`
* `boto3==1.35.0`
* `pandas==3.1.2`

---

## How to Run the Pipeline

Make sure your virtual environment (`venv`) is activated and run the scripts sequentially from the root directory:

### Step 1: Generate Raw Data
Creates 1,000+ dirty order records and uploads them to MinIO/Silo at `s3://lakehouse/landing/orders_raw.csv`.
```bash
python src/01_generate_raw_data.py
```

### Step 2: Bronze Ingestion
Reads the raw CSV from MinIO/Silo, adds ingestion metadata, and saves it as a Delta table at `s3a://lakehouse/bronze/orders` (creating the `_delta_log` directory).
```bash
python src/02_bronze_ingestion.py
```

### Step 3: Silver Cleansing & ACID Merge
Deduplicates orders, standardizes date formats, routes invalid/negative records to `s3a://lakehouse/quarantine/orders_invalid`, and performs a Delta Lake ACID `MERGE` (Upsert) into `s3a://lakehouse/silver/orders`.
```bash
python src/03_silver_cleansing.py
```

### Step 4: Gold Aggregation & Time Travel Audit
Aggregates clean Silver data into BI-ready KPI tables (`daily_revenue` and `category_performance`) under `s3a://lakehouse/gold/` and displays Delta Lake version history.
```bash
python src/04_gold_aggregation.py
```

