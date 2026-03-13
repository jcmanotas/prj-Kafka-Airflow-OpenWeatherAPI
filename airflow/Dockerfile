FROM apache/airflow:2.8.1-python3.11

USER root

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    librdkafka-dev \
    curl \
    && rm -rf /var/lib/apt/lists/*

USER airflow

COPY requirements/airflow.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
