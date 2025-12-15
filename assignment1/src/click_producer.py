import time
import json
import random
import logging
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
from faker import Faker

# 로깅 설정
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# 설정
KAFKA_BOOTSTRAP_SERVERS = 'kafka:29092'
KAFKA_TOPIC = 'click_stream'

fake = Faker()

def generate_click_event():
    """
    가상의 클릭 이벤트 데이터를 생성합니다.
    """
    return {
        'user_id': fake.uuid4(),
        'page_url': fake.uri(),
        'click_time': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
        'referrer': fake.uri() if random.random() > 0.3 else None,
        'user_agent': fake.user_agent()
    }

def main():
    producer = None
    try:
        # Kafka Producer 초기화
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print(f"Producer initialized. Sending messages to topic: {KAFKA_TOPIC}")
    except NoBrokersAvailable as e:
        logging.error(f"Failed to connect to Kafka brokers: {e}")
        return
    except Exception as e:
        logging.error(f"Failed to initialize Kafka Producer: {e}")
        return

    message_count = 0
    last_log_time = time.time()

    try:
        while True:
            try:
                # 데이터 생성
                event_data = generate_click_event()
                
                # Kafka로 전송
                producer.send(KAFKA_TOPIC, value=event_data)
                message_count += 1

                # 1초마다 로그 출력
                current_time = time.time()
                if current_time - last_log_time >= 1.0:
                    logging.info(f"Producer: Sent {message_count} messages in the last second to {KAFKA_TOPIC}.")
                    message_count = 0
                    last_log_time = current_time

                # 전송 간격 조절 (초당 약 10~20개)
                time.sleep(random.uniform(0.05, 0.1))

            except Exception as e:
                logging.error(f"Error sending message: {e}")
                # 일시적인 오류일 수 있으므로 잠시 대기 후 재시도
                time.sleep(1)

    except KeyboardInterrupt:
        logging.info("Stopping producer...")
    except Exception as e:
        logging.error(f"Unexpected error in main loop: {e}")
    finally:
        if producer:
            logging.info("Closing producer...")
            producer.flush()
            producer.close()
            logging.info("Producer closed.")

if __name__ == "__main__":
    main()
