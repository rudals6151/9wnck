FROM apache/airflow:2.7.3-python3.10

USER root

# Install OpenJDK-11 with retry logic
RUN apt-get update && \
    apt-get install -y --fix-missing openjdk-11-jdk || \
    (apt-get clean && apt-get update && apt-get install -y openjdk-11-jdk) && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Set JAVA_HOME
ENV JAVA_HOME /usr/lib/jvm/java-11-openjdk-amd64
ENV PATH $JAVA_HOME/bin:$PATH

USER airflow

# Copy requirements file
COPY requirements.txt /requirements.txt

# Install Python packages
RUN pip install --no-cache-dir -r /requirements.txt
