# Problems 7-10: Kafka, Spark, Airflow Data Pipeline

이 프로젝트는 Kafka, Spark, Airflow를 사용한 실시간 데이터 파이프라인입니다.

## 프로젝트 구조

```
./
├── config/                          # 설정 파일
├── dags/                            # Airflow DAG 파일
│   └── kafka_to_postgres_dag.py     # Kafka → PostgreSQL 파이프라인 DAG
├── docker-compose.yaml              # 전체 서비스 구성
├── Dockerfile                       # Airflow 커스텀 Dockerfile
├── kafka/                           # Kafka 관련 파일
│   └── producer.py                  # Kafka 프로듀서
├── logs/                            # Airflow 로그
├── plugins/                         # Airflow 플러그인
├── README.md                        # 본 문서
├── requirements.txt                 # Python 패키지 목록
└── spark/                           # Spark 관련 파일
    ├── Dockerfile                   # Spark 커스텀 Dockerfile
    ├── jars/                        # Spark JAR 파일
    └── jobs/                        # Spark 작업
        └── consume_kafka_to_postgres_batch.py  # Kafka → PostgreSQL 배치 작업
```

## 서비스 구성

### Problem 7: Docker Compose 클러스터 구성

- **Kafka**: 3개의 브로커 (포트 9092, 9093, 9094)
- **Kafka UI**: http://localhost:8080
- **Spark**: 마스터 1대 + 워커 2대
  - Spark Master UI: http://localhost:8081
  - Worker 1 UI: http://localhost:8082
  - Worker 2 UI: http://localhost:8083
- **Airflow**: 웹서버 + 스케줄러
  - Airflow UI: http://localhost:8088 (admin/admin)
- **PostgreSQL**: 데이터 저장소 (포트 5432)
- **Zookeeper**: Kafka 코디네이터 (포트 2181)

## 실행 방법

### 1. 클러스터 시작

```bash
cd assignment1/problem-7

# 모든 서비스 시작
docker-compose up -d

# 컨테이너 상태 확인
docker ps

# 로그 확인
docker-compose logs -f
```

### 2. Problem 8: Kafka Producer 실행

터미널에서 producer를 실행하여 메시지를 발행합니다:

```bash
# Python 패키지 설치 (로컬 환경)
pip install kafka-python

# Producer 실행
cd kafka
python producer.py
```

메시지 예시:
```json
{
  "user_id": 797,
  "event": "click",
  "timestamp": "2025-05-11T23:39:15.131994"
}
```

**확인**: Kafka UI (http://localhost:8080)에서 'user-events' 토픽의 메시지를 확인하세요.

### 3. Problem 9: Spark Submit으로 배치 처리

Kafka 메시지를 읽어서 PostgreSQL에 저장:

```bash
# Spark 마스터 컨테이너에 접속
docker exec -it spark-master bash

# Spark job 실행
spark-submit \
  --master spark://spark-master:7077 \
  --jars /opt/bitnami/spark/jars/postgresql-42.7.1.jar,/opt/bitnami/spark/jars/spark-sql-kafka-0-10_2.12-3.5.0.jar,/opt/bitnami/spark/jars/kafka-clients-3.5.0.jar,/opt/bitnami/spark/jars/commons-pool2-2.11.1.jar,/opt/bitnami/spark/jars/spark-token-provider-kafka-0-10_2.12-3.5.0.jar \
  /opt/spark-jobs/consume_kafka_to_postgres_batch.py
```

**확인**: PostgreSQL에서 데이터 확인:

```bash
# PostgreSQL 컨테이너에 접속
docker exec -it postgres psql -U airflow -d airflow

# 테이블 확인
SELECT * FROM user_events_stream LIMIT 10;
SELECT COUNT(*) FROM user_events_stream;
```

### 4. Problem 10: Airflow로 자동화

1. **Airflow UI 접속**: http://localhost:8088
   - Username: `admin`
   - Password: `admin`

2. **Spark Connection 설정**:
   - Admin → Connections
   - Connection Id: `spark_default`
   - Connection Type: `Spark`
   - Host: `spark://spark-master`
   - Port: `7077`

3. **DAG 활성화**:
   - DAGs 목록에서 `kafka_to_postgres_dag` 찾기
   - 토글을 켜서 DAG 활성화
   - 5분마다 자동 실행됨

4. **수동 실행**:
   - DAG 클릭 → 재생 버튼 클릭

5. **실행 확인**:
   - Graph View에서 작업 상태 확인
   - Logs에서 상세 로그 확인
   - PostgreSQL에서 데이터 재집계 확인

## 주요 컴포넌트

### Kafka Producer (`kafka/producer.py`)
- 1초마다 랜덤 사용자 이벤트 생성
- 'user-events' 토픽에 JSON 형식으로 발행
- user_id, event, timestamp 포함

### Spark Job (`spark/jobs/consume_kafka_to_postgres_batch.py`)
- Kafka에서 모든 메시지 읽기 (earliest → latest)
- PostgreSQL 테이블 재생성 (overwrite 모드)
- 테이블명: `user_events_stream`

### Airflow DAG (`dags/kafka_to_postgres_dag.py`)
- 5분마다 실행 (`*/5 * * * *`)
- SparkSubmitOperator 사용
- 작업 흐름: log_start → spark_kafka_to_postgres → log_end

## 문제 해결

### 컨테이너가 시작되지 않을 때
```bash
docker-compose down -v
docker-compose up -d
```

### Airflow 초기화가 필요할 때
```bash
docker-compose down -v
docker volume prune -f
docker-compose up -d
```

### Spark 작업이 실패할 때
- Spark Master UI (http://localhost:8081)에서 로그 확인
- Worker 리소스 확인
- JAR 파일이 제대로 로드되었는지 확인

### Kafka 연결 오류
```bash
# Kafka 브로커 상태 확인
docker exec -it kafka-broker-1 kafka-broker-api-versions --bootstrap-server localhost:9092

# 토픽 목록 확인
docker exec -it kafka-broker-1 kafka-topics --list --bootstrap-server localhost:9092
```

## 정리

모든 컨테이너와 볼륨 제거:
```bash
docker-compose down -v
docker system prune -f
```

## 포트 요약

| 서비스 | 포트 | URL |
|--------|------|-----|
| Kafka Broker 1 | 9092 | localhost:9092 |
| Kafka Broker 2 | 9093 | localhost:9093 |
| Kafka Broker 3 | 9094 | localhost:9094 |
| Kafka UI | 8080 | http://localhost:8080 |
| Spark Master | 8081 | http://localhost:8081 |
| Spark Worker 1 | 8082 | http://localhost:8082 |
| Spark Worker 2 | 8083 | http://localhost:8083 |
| Airflow | 8088 | http://localhost:8088 |
| PostgreSQL | 5432 | localhost:5432 |
| Zookeeper | 2181 | localhost:2181 |

## 참고사항

- Airflow 초기 사용자: admin/admin
- PostgreSQL 사용자: airflow/airflow
- 모든 서비스는 `data-network` 네트워크로 연결됨
- Spark 작업은 standalone 모드로 실행됨
- DAG는 기본적으로 pause 상태로 시작됨 (수동 활성화 필요)
