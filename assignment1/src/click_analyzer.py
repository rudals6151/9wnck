import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, desc, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType
import logging

# 로깅 설정
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def main():
    spark = None
    try:
        # SparkSession 초기화
        spark = SparkSession.builder             .appName('ClickStreamAnalyzer')             .master('spark://spark-master:7077')             .config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0')             .getOrCreate()
        
        spark.sparkContext.setLogLevel('WARN')
        logging.info('SparkSession created successfully.')

        # Kafka Source 설정
        kafka_bootstrap_servers = 'kafka:29092'
        topic = 'click_stream'

        # 스키마 정의
        schema = StructType([
            StructField('user_id', StringType(), True),
            StructField('page_url', StringType(), True),
            StructField('click_time', StringType(), True),
            StructField('referrer', StringType(), True),
            StructField('user_agent', StringType(), True)
        ])

        # Kafka 데이터 읽기
        df = spark.readStream             .format('kafka')             .option('kafka.bootstrap.servers', kafka_bootstrap_servers)             .option('subscribe', topic)             .option('startingOffsets', 'latest')             .load()

        # 데이터 파싱 및 Timestamp 변환
        # value 컬럼을 문자열로 변환 후 JSON 파싱
        parsed_df = df.select(from_json(col('value').cast('string'), schema).alias('data'))             .select('data.*')
        
        # click_time을 Timestamp로 변환
        # click_time format is ISO 8601
        formatted_df = parsed_df.withColumn('event_timestamp', to_timestamp(col('click_time')))

        # Top 5 페이지 분석 로직
        # 1분 윈도우, 5초 슬라이딩
        # Watermark is important for windowed aggregations to handle late data and state cleanup
        windowed_counts = formatted_df             .withWatermark('event_timestamp', '1 minute')             .groupBy(
                window(col('event_timestamp'), '1 minute', '5 seconds'),
                col('page_url')
            )             .count()

        # 정렬 및 상위 5개 추출
        top_pages = windowed_counts             .orderBy(desc('count'))             .limit(5)

        # 결과 출력
        query = top_pages.writeStream             .outputMode('complete')             .format('console')             .option('truncate', 'false')             .start()

        query.awaitTermination()

    except Exception as e:
        logging.error(f'An error occurred: {e}')
        sys.exit(1)
    finally:
        if spark:
            spark.stop()
            logging.info('SparkSession stopped.')

if __name__ == '__main__':
    main()
