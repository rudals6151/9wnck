FROM python:3.9-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 소스 코드는 docker-compose에서 볼륨으로 마운트하지만, 
# 기본 구조를 위해 복사해둘 수도 있습니다.
COPY assignment1/src /app/src

CMD ["python", "/app/src/click_producer.py"]
