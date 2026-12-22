import os
from datetime import datetime

from clickhouse_driver import Client
from pyspark.sql import SparkSession


spark = (
    SparkSession.builder
    .appName("S3ToClickHouse")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["S3_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["S3_SECRET_KEY"])
    .config("spark.hadoop.fs.s3a.endpoint", os.environ.get("S3_ENDPOINT", "http://garage:3900"))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.endpoint.region", os.environ.get("S3_REGION", "garage"))
    .config(
        "spark.hadoop.fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem",
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


df = spark.read.parquet("s3a://bucket/kafka_output")


client = Client(
    host="clickhouse",
    port=9000,
    database="sales",
    user=os.environ.get("CLICKHOUSE_USER", "default"),
    password=os.environ.get("CLICKHOUSE_PASSWORD", ""),
)


existing_ids = {
    row[0]
    for row in client.execute(
        "SELECT event_id FROM raw_sales"
    )
}


df = df.filter(~df.event_id.isin(existing_ids))


print("Новые данные из S3:")
df.show(truncate=False)


rows = df.collect()


data = [
    (
        row.event_id,
        datetime.fromisoformat(
            row.event_time.replace("Z", "+00:00")
        ),
        row.product_id,
        row.product_name,
        row.category,
        row.price,
        row.quantity,
        row.customer_id,
        row.country,
    )
    for row in rows
]


if data:
    client.execute(
        """
        INSERT INTO raw_sales
        (
            event_id,
            event_time,
            product_id,
            product_name,
            category,
            price,
            quantity,
            customer_id,
            country
        )
        VALUES
        """,
        data,
    )


print(f"Новых строк загружено в ClickHouse: {len(data)}")


client.disconnect()
spark.stop()
