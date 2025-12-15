"""Spark Structured Streaming job to compute top pages and top users from click_stream.

This script extends problem 3 to add Top 3 users analysis for problem 4.
Runs two streaming queries simultaneously: Top 5 pages and Top 3 users.
"""
import logging
from typing import Optional
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, desc, from_json, to_timestamp, window, count
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
KAFKA_TOPIC = "click_stream"
SPARK_MASTER_URL = "spark://spark-master:7077"
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"
CHECKPOINT_LOCATION_PAGES = "/tmp/spark_checkpoints/problem4_top_pages"
CHECKPOINT_LOCATION_USERS = "/tmp/spark_checkpoints/problem4_top_users"

CLICK_SCHEMA = StructType(
    [
        StructField("user_id", StringType(), True),
        StructField("page_url", StringType(), True),
        StructField("click_time", StringType(), True),
        StructField("referrer", StringType(), True),
        StructField("user_agent", StringType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)


def create_spark_session() -> Optional[SparkSession]:
    """Create a SparkSession configured for Kafka streaming."""
    try:
        spark = (
            SparkSession.builder.appName("ClickStreamAnalyzer")
            .master(SPARK_MASTER_URL)
            .config("spark.jars.packages", KAFKA_PACKAGE)
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        logging.info("SparkSession created.")
        return spark
    except Exception as exc:  # pragma: no cover - defensive path
        logging.error("Failed to create SparkSession: %s", exc, exc_info=True)
        return None


def read_click_stream(spark: SparkSession):
    """Read and parse click_stream messages from Kafka with permissive parsing."""
    raw_stream_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed_df = (
        raw_stream_df.selectExpr("CAST(value AS STRING) as json_value")
        .select(from_json(col("json_value"), CLICK_SCHEMA, {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"}).alias("data"))
        .select("data.*")
    )

    cleaned_df = parsed_df.filter(col("_corrupt_record").isNull())

    clicks_with_ts_df = cleaned_df.withColumn("event_timestamp", to_timestamp(col("click_time")))

    valid_clicks_df = clicks_with_ts_df.filter(col("event_timestamp").isNotNull())
    return valid_clicks_df


def build_top_pages_stream(clicks_df):
    """Aggregate clicks to produce the top 5 pages in the last minute."""
    aggregated_df = (
        clicks_df.withWatermark("event_timestamp", "1 minute")
        .groupBy(window(col("event_timestamp"), "1 minute", "5 seconds"), col("page_url"))
        .agg(count("*").alias("click_count"))
        .orderBy(desc("click_count"))
        .limit(5)
    )
    return aggregated_df


def build_top_users_stream(clicks_df):
    """Aggregate clicks to produce the top 3 users in the last minute."""
    aggregated_df = (
        clicks_df.withWatermark("event_timestamp", "1 minute")
        .groupBy(window(col("event_timestamp"), "1 minute", "5 seconds"), col("user_id"))
        .agg(count("*").alias("click_count"))
        .orderBy(desc("click_count"))
        .limit(3)
    )
    return aggregated_df


def start_top_pages_query(aggregated_df):
    """Start console sink for top pages stream."""
    return (
        aggregated_df.writeStream.outputMode("complete")
        .format("console")
        .option("truncate", False)
        .option("checkpointLocation", CHECKPOINT_LOCATION_PAGES)
        .queryName("top_pages")
        .start()
    )


def start_top_users_query(aggregated_df):
    """Start console sink for top users stream."""
    return (
        aggregated_df.writeStream.outputMode("complete")
        .format("console")
        .option("truncate", False)
        .option("checkpointLocation", CHECKPOINT_LOCATION_USERS)
        .queryName("top_users")
        .start()
    )


def main():
    spark = create_spark_session()
    if spark is None:
        return

    try:
        # Read click stream data
        clicks_df = read_click_stream(spark)
        
        # Build aggregations for both analyses
        logging.info("Building Top 5 Pages analysis...")
        top_pages_df = build_top_pages_stream(clicks_df)
        
        logging.info("Building Top 3 Users analysis...")
        top_users_df = build_top_users_stream(clicks_df)
        
        # Start both streaming queries
        logging.info("Starting Top Pages query...")
        pages_query = start_top_pages_query(top_pages_df)
        
        logging.info("Starting Top Users query...")
        users_query = start_top_users_query(top_users_df)
        
        logging.info("Both streaming queries started; waiting for termination...")
        
        # Wait for any query to terminate
        spark.streams.awaitAnyTermination()
        
    except KeyboardInterrupt:
        logging.info("KeyboardInterrupt received, stopping queries...")
    except Exception as exc:  # pragma: no cover - defensive path
        logging.error("Error in streaming application: %s", exc, exc_info=True)
    finally:
        logging.info("Stopping SparkSession...")
        spark.stop()
        logging.info("SparkSession stopped.")


if __name__ == "__main__":
    main()
