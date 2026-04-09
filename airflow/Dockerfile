FROM apache/airflow:2.8.2-python3.9

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir --timeout=120 --retries=5 "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt
