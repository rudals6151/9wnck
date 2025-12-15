"""Spark Structured Streaming job to detect suspicious activity patterns.

This script extends the click stream analysis to detect suspicious activity:
- Detects users who click 5 or more distinct pages within 30 seconds
- Sends detected patterns to Kafka topic 'suspicious_activity'
- Uses foreachBatch to write results to Kafka

For Problem 5: Suspicious Activity Pattern Detection
"""
import logging
import json
from typing import Optional
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, desc, from_json, to_timestamp, window, count, approx_count_distinct
)
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from kafka import KafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

# Kafka & Spark 설정
KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
KAFKA_INPUT_TOPIC = "click_stream"
KAFKA_OUTPUT_TOPIC = "suspicious_activity"
SPARK_MASTER_URL = "spark://spark-master:7077"
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"
CHECKPOINT_LOCATION = "/tmp/spark_checkpoints/problem5_suspicious_activity"

# 클릭 스트림 스키마
CLICK_SCHEMA = StructType([
    StructField("user_id", StringType(), True),
    StructField("page_url", StringType(), True),
    StructField("click_time", StringType(), True),
    StructField("referrer", StringType(), True),
    StructField("user_agent", StringType(), True),
    StructField("_corrupt_record", StringType(), True),
])


def create_spark_session() -> Optional[SparkSession]:
    """Create a SparkSession configured for Kafka streaming."""
    try:
        spark = (
            SparkSession.builder
            .appName("SuspiciousActivityDetector")
            .master(SPARK_MASTER_URL)
            .config("spark.jars.packages", KAFKA_PACKAGE)
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        logging.info("SparkSession created for Suspicious Activity Detection.")
        return spark
    except Exception as exc:
        logging.error(f"Failed to create SparkSession: {exc}", exc_info=True)
        return None


def read_click_stream(spark: SparkSession) -> DataFrame:
    """Read and parse click_stream messages from Kafka."""
    raw_stream_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_INPUT_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed_df = (
        raw_stream_df.selectExpr("CAST(value AS STRING) as json_value")
        .select(from_json(
            col("json_value"), 
            CLICK_SCHEMA, 
            {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"}
        ).alias("data"))
        .select("data.*")
    )

    cleaned_df = parsed_df.filter(col("_corrupt_record").isNull())
    clicks_with_ts_df = cleaned_df.withColumn(
        "event_timestamp", 
        to_timestamp(col("click_time"))
    )
    valid_clicks_df = clicks_with_ts_df.filter(col("event_timestamp").isNotNull())
    
    return valid_clicks_df


def build_suspicious_activity_stream(clicks_df: DataFrame) -> DataFrame:
    """
    Detect suspicious activity patterns:
    - 30-second sliding window (sliding every 10 seconds)
    - Group by user_id
    - Count distinct page_urls
    - Filter users with 5+ distinct pages in the window
    
    Returns DataFrame with: window, user_id, distinct_page_count
    """
    suspicious_df = (
        clicks_df
        .withWatermark("event_timestamp", "1 minute")
        .groupBy(
            window(col("event_timestamp"), "30 seconds", "10 seconds"),
            col("user_id")
        )
        .agg(approx_count_distinct("page_url").alias("distinct_page_count"))
        .filter(col("distinct_page_count") >= 5)
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("user_id"),
            col("distinct_page_count")
        )
    )
    
    return suspicious_df


def send_to_kafka_batch(batch_df: DataFrame, batch_id: int):
    """
    foreachBatch function to send suspicious activity to Kafka.
    
    This function is called for each micro-batch and sends the detected
    suspicious activities to the Kafka topic 'suspicious_activity'.
    """
    if batch_df.isEmpty():
        logging.info(f"Batch {batch_id}: No suspicious activity detected.")
        return
    
    logging.info(f"\n{'='*80}")
    logging.info(f"🚨 Batch {batch_id}: Suspicious Activity Detected!")
    logging.info(f"{'='*80}")
    
    # Collect results from this batch
    results = batch_df.collect()
    
    # Initialize Kafka Producer (created per batch)
    producer = None
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        for row in results:
            message = {
                'user_id': row['user_id'],
                'window_start': row['window_start'].strftime('%Y-%m-%dT%H:%M:%SZ'),
                'window_end': row['window_end'].strftime('%Y-%m-%dT%H:%M:%SZ'),
                'distinct_page_count': int(row['distinct_page_count']),
                'detection_time': row['window_end'].strftime('%Y-%m-%dT%H:%M:%SZ')
            }
            
            # Send to Kafka
            producer.send(KAFKA_OUTPUT_TOPIC, value=message)
            
            # Log the detection
            logging.info(
                f"   🔴 User: {row['user_id'][:30]}... | "
                f"Window: {row['window_start'].strftime('%H:%M:%S')} - "
                f"{row['window_end'].strftime('%H:%M:%S')} | "
                f"Distinct Pages: {row['distinct_page_count']}"
            )
            logging.info(f"      ➤ Sent to Kafka topic: {KAFKA_OUTPUT_TOPIC}")
        
        producer.flush()
        logging.info(f"✅ Batch {batch_id}: Successfully sent {len(results)} suspicious activities to Kafka")
        logging.info(f"{'='*80}\n")
        
    except Exception as e:
        logging.error(f"❌ Error sending to Kafka in batch {batch_id}: {e}")
    finally:
        if producer:
            producer.close()


def start_suspicious_activity_detection(suspicious_df: DataFrame):
    """
    Start the streaming query that detects suspicious activity
    and sends results to Kafka using foreachBatch.
    """
    query = (
        suspicious_df.writeStream
        .foreachBatch(send_to_kafka_batch)
        .outputMode("update")
        .option("checkpointLocation", CHECKPOINT_LOCATION)
        .trigger(processingTime="10 seconds")
        .start()
    )
    
    return query


def main():
    """Main execution function."""
    logging.info("\n" + "="*80)
    logging.info("🔍 Starting Suspicious Activity Detection System")
    logging.info("="*80)
    logging.info(f"Input Topic: {KAFKA_INPUT_TOPIC}")
    logging.info(f"Output Topic: {KAFKA_OUTPUT_TOPIC}")
    logging.info(f"Detection Criteria: 5+ distinct pages within 30 seconds")
    logging.info(f"Update Interval: Every 10 seconds")
    logging.info("="*80 + "\n")
    
    # Create Spark session
    spark = create_spark_session()
    if not spark:
        logging.error("Failed to create Spark session. Exiting.")
        return
    
    try:
        # Read click stream
        clicks_df = read_click_stream(spark)
        logging.info("✅ Click stream reading configured.")
        
        # Build suspicious activity detection stream
        suspicious_df = build_suspicious_activity_stream(clicks_df)
        logging.info("✅ Suspicious activity detection logic configured.")
        
        # Start streaming query
        query = start_suspicious_activity_detection(suspicious_df)
        logging.info("✅ Streaming query started. Monitoring for suspicious activity...\n")
        
        # Wait for termination
        query.awaitTermination()
        
    except KeyboardInterrupt:
        logging.info("\n🛑 Streaming query stopped by user (Ctrl+C)")
    except Exception as e:
        logging.error(f"❌ Error in main execution: {e}", exc_info=True)
    finally:
        if spark:
            spark.stop()
            logging.info("SparkSession stopped.")


if __name__ == "__main__":
    main()
