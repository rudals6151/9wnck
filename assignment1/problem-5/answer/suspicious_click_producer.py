"""
문제 5: 의심스러운 활동 패턴 생성을 위한 클릭 스트림 데이터 프로듀서

이 스크립트는 특정 사용자(suspicious_user_007)가 30초 이내에 
5개 이상의 서로 다른 페이지를 클릭하는 패턴을 생성하여 
의심스러운 활동 감지 로직을 테스트합니다.
"""

import time
import json
from kafka import KafkaProducer
from faker import Faker
import logging
import random

# 로깅 설정
logging.basicConfig(
    level=logging.INFO, 
    format='%(asctime)s - %(levelname)s - %(message)s'
)

# Kafka 설정
KAFKA_BOOTSTRAP_SERVERS = 'kafka:29092'  # Docker 내부에서 접속
KAFKA_TOPIC = 'click_stream'
SUSPICIOUS_USER_ID = "suspicious_user_007"

fake = Faker()


def generate_suspicious_pattern(producer: KafkaProducer, num_clicks: int = 7):
    """
    의심스러운 활동 패턴을 생성합니다.
    - 동일한 user_id가 짧은 시간(30초 이내)에 여러 다른 페이지를 클릭
    
    Args:
        producer: KafkaProducer 인스턴스
        num_clicks: 생성할 클릭 이벤트 수 (기본값: 7개, 5개 이상이어야 감지됨)
    """
    logging.info(f"🚨 Generating suspicious pattern for user: {SUSPICIOUS_USER_ID}")
    logging.info(f"   Will generate {num_clicks} clicks to different pages in ~20 seconds")
    
    sent_count = 0
    for i in range(num_clicks):
        event = {
            'user_id': SUSPICIOUS_USER_ID,
            'page_url': fake.uri(),  # 매번 다른 페이지 URL 생성
            'click_time': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
            'referrer': fake.uri() if random.random() > 0.5 else None,
            'user_agent': fake.user_agent()
        }
        
        try:
            producer.send(KAFKA_TOPIC, value=event)
            sent_count += 1
            logging.info(f"   Click {i+1}/{num_clicks} sent - Page: {event['page_url'][:50]}...")
        except Exception as e:
            logging.error(f"Failed to send suspicious click event: {e}")
        
        # 각 클릭 사이에 짧은 간격 (총 20초 안에 모든 클릭 완료)
        time.sleep(2.5)
    
    producer.flush()
    logging.info(f"✅ Suspicious pattern completed! Sent {sent_count} clicks for {SUSPICIOUS_USER_ID}")


def generate_normal_click(producer: KafkaProducer):
    """일반적인 클릭 이벤트를 생성합니다."""
    event = {
        'user_id': fake.uuid4(),
        'page_url': fake.uri(),
        'click_time': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
        'referrer': fake.uri() if random.random() > 0.3 else None,
        'user_agent': fake.user_agent()
    }
    
    try:
        producer.send(KAFKA_TOPIC, value=event)
    except Exception as e:
        logging.error(f"Failed to send normal click event: {e}")


def main():
    """메인 실행 함수"""
    producer = None
    
    try:
        # Kafka Producer 초기화
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        )
        logging.info(f"Kafka Producer initialized. Target topic: {KAFKA_TOPIC}")
        logging.info(f"Bootstrap servers: {KAFKA_BOOTSTRAP_SERVERS}")
        
        message_count = 0
        suspicious_pattern_interval = 60  # 60초마다 의심스러운 패턴 생성
        last_suspicious_time = time.time() - suspicious_pattern_interval  # 첫 실행 시 바로 시작
        
        logging.info("="*70)
        logging.info("Starting Click Stream Producer with Suspicious Pattern Generation")
        logging.info("="*70)
        logging.info(f"- Normal clicks: ~10 per second")
        logging.info(f"- Suspicious pattern: Every {suspicious_pattern_interval} seconds")
        logging.info(f"- Suspicious user: {SUSPICIOUS_USER_ID}")
        logging.info("="*70)
        
        while True:
            current_time = time.time()
            
            # 의심스러운 패턴 생성 시간 체크
            if current_time - last_suspicious_time >= suspicious_pattern_interval:
                logging.info("\n" + "="*70)
                generate_suspicious_pattern(producer, num_clicks=7)
                logging.info("="*70 + "\n")
                last_suspicious_time = current_time
                time.sleep(5)  # 의심스러운 패턴 후 잠깐 대기
            
            # 일반 클릭 이벤트 생성 (초당 약 10개)
            batch_size = 10
            for _ in range(batch_size):
                generate_normal_click(producer)
                message_count += 1
            
            # 1초에 한 번 상태 로그
            if message_count % 100 == 0:
                logging.info(f"Total messages sent: {message_count} (Normal clicks)")
            
            time.sleep(1)
            
    except KeyboardInterrupt:
        logging.info("\n\n🛑 Producer stopped by user (Ctrl+C)")
    except Exception as e:
        logging.error(f"Error occurred: {e}")
    finally:
        if producer:
            producer.flush()
            producer.close()
            logging.info("Kafka Producer closed.")


if __name__ == "__main__":
    main()
