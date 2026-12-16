#!/usr/bin/env python3
"""
Batch loader from PostgreSQL to S3
"""

import os

from pyspark.sql import SparkSession


def create_spark_session():
    spark = SparkSession.builder.appName("PostgresToS3").getOrCreate()

    hadoop_conf = spark._jsc.hadoopConfiguration()
    hadoop_conf.set("fs.s3a.access.key", os.environ["S3_ACCESS_KEY"])
    hadoop_conf.set("fs.s3a.secret.key", os.environ["S3_SECRET_KEY"])
    hadoop_conf.set("fs.s3a.endpoint", os.environ.get("S3_ENDPOINT", "http://garage:3900"))
    hadoop_conf.set("fs.s3a.path.style.access", "true")
    hadoop_conf.set("fs.s3a.endpoint.region", os.environ.get("S3_REGION", "garage"))

    return spark


def main():
    host = os.environ.get("POSTGRES_HOST", "postgres-dwh")
    port = os.environ.get("POSTGRES_PORT", "5432")
    db = os.environ["POSTGRES_DB"]
    user = os.environ["POSTGRES_USER"]
    password = os.environ["POSTGRES_PASSWORD"]
    jdbc_url = f"jdbc:postgresql://{host}:{port}/{db}"
    table = "orders"
    output_path = "s3a://bucket/batch_output/"

    spark = create_spark_session()

    try:
        df = (
            spark.read.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", table)
            .option("user", user)
            .option("password", password)
            .option("driver", "org.postgresql.Driver")
            .load()
        )

        print(f"загружено строк: {df.count()}")
        df.printSchema()

        df.write.mode("overwrite").parquet(output_path)

    except Exception as e:
        print(str(e))
        raise e
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
