from __future__ import annotations

import os


def create_spark(app_name: str):
    try:
        from pyspark.sql import SparkSession
    except ImportError as error:
        raise RuntimeError("The Spark jobs run in the Docker image; install pyspark to run them locally.") from error

    package_coordinates = ",".join(
        [
            "io.delta:delta-spark_2.12:3.3.2",
            "org.apache.hadoop:hadoop-aws:3.3.4",
            "com.amazonaws:aws-java-sdk-bundle:1.12.262",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6",
        ]
    )
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[2]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config(
            "spark.delta.logStore.class",
            "org.apache.spark.sql.delta.storage.S3SingleDriverLogStore",
        )
        .config("spark.jars.packages", package_coordinates)
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "4"))
        .config("spark.hadoop.fs.s3a.endpoint", os.environ.get("S3_ENDPOINT", "http://garage:3900"))
        .config("spark.hadoop.fs.s3a.access.key", os.environ["GARAGE_DEFAULT_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["GARAGE_DEFAULT_SECRET_KEY"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.endpoint.region", "garage")
    )
    return builder.getOrCreate()


def delta_path(table: str) -> str:
    bucket = os.environ.get("WIKIPULSE_BUCKET", "wikipulse")
    return f"s3a://{bucket}/delta/{table}"
