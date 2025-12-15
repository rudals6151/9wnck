"""
PySpark Batch Job: Consume from Kafka and Write to PostgreSQL
This job reads all messages from the 'user-events' Kafka topic
and writes them to a PostgreSQL table, recreating the table each time.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

def create_spark_session():
    """Create and return a Spark session"""
    return SparkSession.builder \
        .appName("KafkaToPostgreSQL") \
        .master("spark://spark-master:7077") \
        .config("spark.jars", "/opt/spark/jars/postgresql-42.7.1.jar") \
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
        .getOrCreate()

def read_from_kafka(spark):
    """Read data from Kafka topic"""
    # Define schema for the JSON messages
    schema = StructType([
        StructField("user_id", IntegerType(), True),
        StructField("event", StringType(), True),
        StructField("timestamp", StringType(), True)
    ])
    
    # Read from Kafka (batch mode - read all available data)
    df = spark.read \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka-broker-1:29092,kafka-broker-2:29093,kafka-broker-3:29094") \
        .option("subscribe", "user-events") \
        .option("startingOffsets", "earliest") \
        .option("endingOffsets", "latest") \
        .load()
    
    # Parse the JSON value
    parsed_df = df.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")
    
    return parsed_df

def write_to_postgresql(df, mode="overwrite"):
    """Write DataFrame to PostgreSQL"""
    jdbc_url = "jdbc:postgresql://postgres:5432/airflow"
    connection_properties = {
        "user": "airflow",
        "password": "airflow",
        "driver": "org.postgresql.Driver"
    }
    
    # Write to PostgreSQL
    df.write \
        .jdbc(
            url=jdbc_url,
            table="user_events_stream",
            mode=mode,
            properties=connection_properties
        )

def main():
    """Main function"""
    print("=" * 60)
    print("Starting Kafka to PostgreSQL Batch Job")
    print("=" * 60)
    
    # Create Spark session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    try:
        # Read from Kafka
        print("Reading data from Kafka topic 'user-events'...")
        df = read_from_kafka(spark)
        
        # Show some data
        count = df.count()
        print(f"Total records read from Kafka: {count}")
        
        if count > 0:
            print("\nSample data (first 10 rows):")
            df.show(10, truncate=False)
            
            # Write to PostgreSQL (overwrite mode - drops and recreates table)
            print("\nWriting data to PostgreSQL table 'user_events_stream'...")
            write_to_postgresql(df, mode="overwrite")
            
            print(f"Successfully wrote {count} records to PostgreSQL!")
        else:
            print("No data found in Kafka topic.")
            # Still create empty table
            print("Creating empty table in PostgreSQL...")
            write_to_postgresql(df, mode="overwrite")
            
    except Exception as e:
        print(f"Error: {e}")
        raise
    finally:
        print("\nStopping Spark session...")
        spark.stop()
        print("Job completed!")
        print("=" * 60)

if __name__ == "__main__":
    main()
