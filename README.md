# Product View Real-Time Data Pipeline

This repository contains a robust, end-to-end real-time data pipeline designed to ingest, process, and analyze clickstream events from a product-based platform. The system leverages a modern data stack to transform raw Kafka streams into actionable insights stored in PostgreSQL and visualized through Apache Superset.

## System Architecture

The project follows a Lambda-lite architecture focused on real-time stream processing and data enrichment:

1. **Ingestion Tier**: Raw events are streamed into **Apache Kafka** topics (e.g., `product_view`).
2. **Processing Tier**: **Apache Spark Streaming** consumes the Kafka topics, performs schema validation, and extracts user-agent metadata.
3. **Enrichment Tier**: A dedicated **Web Crawler** (Python/BeautifulSoup) runs asynchronously to fetch product names from live URLs, enriching the dimensional tables.
4. **Storage Tier**: Processed data is persisted into a **PostgreSQL** data warehouse using a Star Schema design.
5. **Visualization Tier**: **Apache Superset** connects to PostgreSQL to provide real-time dashboards and analytical reports.

---

## Key Components

### 1. Apache Kafka (Message Broker)

Acts as the central nervous system of the pipeline, decoupling data producers from consumers. It ensures high-throughput ingestion of `product_view` events, including details like `device_id`, `current_url`, `ip`, and `user_agent`.

### 2. Apache Spark Streaming (ETL Engine)

The core processing logic resides in `spark_streaming.py`. It performs:

* **JSON Parsing**: Converts raw Kafka strings into structured DataFrames based on a predefined schema.
* **User-Agent Parsing**: Utilizes custom UDFs (User Defined Functions) to extract browser family, OS, and device types from raw strings.
* **Micro-batch Persistence**: Implements a `PostgresManager` to perform bulk inserts into the database, handling conflicts with `ON CONFLICT DO NOTHING` to ensure idempotency.

### 3. Web Crawler (Data Enrichment)

The `ProductCrawler` class in `crawl_name_product.py` identifies products in the `dim_product` table that lack names. It fetches the HTML from the `current_url`, parses the page title using BeautifulSoup, and updates the database. This ensures the analytical reports display human-readable names instead of just IDs.

### 4. PostgreSQL (Data Warehouse)

The system organizes data into a relational schema optimized for OLAP:

* **Fact Table**: `fact_view_product_detail` (stores every view event).
* **Dimension Tables**: `dim_product`, `dim_customer`, `dim_user_agent`, `dim_location`, and `dim_date`.
<img width="601" height="389" alt="Picture1" src="https://github.com/user-attachments/assets/f7132c24-644c-4070-9452-13f9e6e8a5b4" />


---

## Real-Time Analytics & Visualization

### Apache Superset Dashboards

Apache Superset is used to build an interactive BI layer on top of the PostgreSQL data. It connects via SQLAlchemy and provides real-time visibility into the following metrics:

* **Top 10 Products**: Highest views for the current day based on `product_id`.
* **Geographic Distribution**: Top 10 countries with the highest views (derived from domain analysis).
* **Traffic Sources**: Top 5 `referrer_url` rankings.
* **Market Insights**: Store views filtered by country, sorted by popularity.
* **Temporal Trends**: Hourly view distribution for specific products.
* **Technical Analytics**: Hourly view data grouped by Browser and Operating System.

<img width="1898" height="889" alt="Screenshot 2026-03-07 174852" src="https://github.com/user-attachments/assets/7380d754-77c0-456d-8149-6ca64025f6c9" />

Superset's "SQL Lab" allows for complex ad-hoc queries, while the dashboard refresh intervals ensure the data remains "real-time" for stakeholders.

---

## 📂 Project Structure

```text
DoanMinhToan_LV2_project_02/
├── browser/                # User-agent parsing logic & UDFs
│   ├── browser.py          # UDF definitions for Spark
│   └── __init__.py
├── crawl_name_product.py   # Web crawler for product name enrichment
├── db_utils.py             # PostgreSQL connection and bulk insert logic
├── spark_streaming.py      # Main Spark Streaming application
├── requirements.txt        # Python dependencies (psycopg2, bs4, etc.)
├── config.ini              # Kafka and Postgres configurations
└── lenhchay.txt            # Deployment and Docker execution commands

```

---

## 🔧 Installation & Deployment

### Prerequisites

* Docker & Docker Compose
* Python 3.12+
* Apache Spark 3.5.x

### Deployment Steps

1. **Configure Environment**: Update `config.ini` with your Kafka bootstrap servers and PostgreSQL credentials.
2. **Package Dependencies**: Use the provided commands to package the environment and browser modules.
```bash
zip -r browser.zip browser/*
Compress-Archive -Path .\project_spark\* -DestinationPath project_spark.zip

```


3. **Run with Docker**: Execute the Spark Submit command within the containerized environment.
```bash
spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 \
    --archives pyspark_venv.tar.gz#environment \
    --py-files project_spark.zip,browser.zip \
    spark_streaming.py

```



---
