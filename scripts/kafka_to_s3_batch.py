import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
)


spark = (
    SparkSession.builder
    .appName("KafkaToS3Batch")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


hadoop_conf = spark._jsc.hadoopConfiguration()

hadoop_conf.set("fs.s3a.access.key", os.environ["S3_ACCESS_KEY"])
hadoop_conf.set("fs.s3a.secret.key", os.environ["S3_SECRET_KEY"])
hadoop_conf.set("fs.s3a.endpoint", os.environ.get("S3_ENDPOINT", "http://garage:3900"))
hadoop_conf.set("fs.s3a.path.style.access", "true")
hadoop_conf.set("fs.s3a.endpoint.region", os.environ.get("S3_REGION", "garage"))
hadoop_conf.set(
    "fs.s3a.impl",
    "org.apache.hadoop.fs.s3a.S3AFileSystem",
)


sale_schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_time", StringType(), False),
    StructField("product_id", IntegerType(), False),
    StructField("product_name", StringType(), False),
    StructField("category", StringType(), False),
    StructField("price", DoubleType(), False),
    StructField("quantity", IntegerType(), False),
    StructField("customer_id", IntegerType(), False),
    StructField("country", StringType(), False),
])


df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "product_sales")
    .option("startingOffsets", "latest")
    .load()
)


df_json = df.selectExpr("CAST(value AS STRING) AS json_value")


sales_df = (
    df_json
    .select(
        from_json(col("json_value"), sale_schema).alias("sale")
    )
    .select("sale.*")
)


query = (
    sales_df.writeStream
    .format("parquet")
    .option("path", "s3a://bucket/kafka_output")
    .option(
    "checkpointLocation",
    "/tmp/kafka_to_s3_batch_checkpoint"
    )
    .outputMode("append")
    .trigger(once=True)
    .start()
)

query.awaitTermination()

print("Новые данные успешно записаны в S3.")

spark.stop()
