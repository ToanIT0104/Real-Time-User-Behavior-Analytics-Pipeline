import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StringType
import threading
from db_utils import PostgresManager
from browser.browser import (
    browser_family_udf, browser_version_udf, os_family_udf, os_version_udf,
    device_family_udf, device_brand_udf, device_model_udf,
    is_mobile_udf, is_tablet_udf, is_touch_capable_udf, is_pc_udf, is_bot_udf
)
from crawl_name_product import ProductCrawler

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("SparkStreamingApp")

pg_conf = {
    "host": "postgres",
    "port": "5432",
    "user": "postgres",
    "password": "123456",
    "db": "kafkadata"
}

source_kafka = {
    "bootstrap_servers": "46.202.167.130:9094,46.202.167.130:9194,46.202.167.130:9294",
    "security_protocol": "SASL_PLAINTEXT",
    "sasl_mechanisms": "PLAIN",
    "sasl_username": "kafka",
    "sasl_password": "UnigapKafka@2024",
    "group_id": "minhtoan-consumer-group",
    "auto_offset_reset": "latest",
    "topic": "product_view"
}

spark = SparkSession.builder \
    .appName("SparkStreamingApp") \
    .master("spark://spark:7077") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.3") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
log.info("Spark Session started")

kafka_options = {
    "kafka.bootstrap.servers": source_kafka["bootstrap_servers"],
    "subscribe": source_kafka["topic"],
    "startingOffsets": source_kafka.get("auto_offset_reset", "latest")
}

if source_kafka["security_protocol"].startswith("SASL"):
    kafka_options.update({
        "kafka.security.protocol": source_kafka["security_protocol"],
        "kafka.sasl.mechanism": source_kafka.get("sasl_mechanisms", "PLAIN"),
        "kafka.sasl.jaas.config": f"org.apache.kafka.common.security.plain.PlainLoginModule required "
                                  f"username='{source_kafka['sasl_username']}' "
                                  f"password='{source_kafka['sasl_password']}';"
    })

# ----------- Định nghĩa schema cho Kafka JSON -----------

schema = StructType() \
    .add("id", StringType()) \
    .add("product_id", StringType()) \
    .add("collection", StringType()) \
    .add("user_agent", StringType()) \
    .add("device_id", StringType()) \
    .add("email", StringType()) \
    .add("ip", StringType()) \
    .add("local_time", StringType()) \
    .add("option", StringType()) \
    .add("current_url", StringType()) \
    .add("referrer_url", StringType()) \
    .add("store_id", StringType()) \
    .add("time_stamp", StringType())

# ----------- Đọc Kafka stream và parse JSON trực tiếp theo schema -----------

parsed_df = spark.readStream \
    .format("kafka") \
    .options(**kafka_options) \
    .option("failOnDataLoss", "false") \
    .load() \
    .selectExpr("CAST(value AS STRING) as json_str") \
    .withColumn("jsonData", from_json("json_str", schema)) \
    .select("jsonData.*")

# ----------- Thêm các user_agent UDF -----------

ua_df = parsed_df \
    .withColumn("browser_family", browser_family_udf("user_agent")) \
    .withColumn("browser_version", browser_version_udf("user_agent")) \
    .withColumn("os_family", os_family_udf("user_agent")) \
    .withColumn("os_version", os_version_udf("user_agent")) \
    .withColumn("device_family", device_family_udf("user_agent")) \
    .withColumn("device_brand", device_brand_udf("user_agent")) \
    .withColumn("device_model", device_model_udf("user_agent")) \
    .withColumn("is_mobile", is_mobile_udf("user_agent")) \
    .withColumn("is_tablet", is_tablet_udf("user_agent")) \
    .withColumn("is_touch_capable", is_touch_capable_udf("user_agent")) \
    .withColumn("is_pc", is_pc_udf("user_agent")) \
    .withColumn("is_bot", is_bot_udf("user_agent"))

# ----------- Khởi tạo PostgresManager -----------

pg_manager = PostgresManager(pg_conf)

# ----------- Hàm xử lý batch và partition -----------

def process_partition(rows):
    rows_list = list(rows)
    pg_manager.insert_product_view(rows_list)
    pg_manager.insert_customer(rows_list)
    pg_manager.insert_product(rows_list)
    pg_manager.insert_view_product_detail(rows_list)

def process_partition_ua(rows):
    pg_manager.insert_user_agent(rows)

def process_batch(batch_df, batch_id):
    batch_df.foreachPartition(process_partition)

def process_batch_ua(batch_df, batch_id):
    batch_df.foreachPartition(process_partition_ua)

# ----------- Stream write -----------

parsed_df_valid = parsed_df.filter(col("product_id").isNotNull())

query_1 = parsed_df_valid.writeStream \
    .foreachBatch(process_batch) \
    .outputMode("append") \
    .option("checkpointLocation", "/tmp/spark_checkpoints/upsert_demo_products") \
    .start()

query_2 = ua_df.writeStream \
    .foreachBatch(process_batch_ua) \
    .outputMode("append") \
    .option("checkpointLocation", "/tmp/spark_checkpoints/upsert_demo_ua") \
    .start()

# ----------- Thread crawl product bổ sung -----------

crawler = ProductCrawler(pg_conf)

def crawl_loop():
    while True:
        crawler.enrich_products(limit=100)
        import time
        time.sleep(5)

crawl_thread = threading.Thread(target=crawl_loop, daemon=True)
crawl_thread.start()

query_1.awaitTermination()
query_2.awaitTermination()
