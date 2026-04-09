FROM python:3.9-slim

RUN pip install --no-cache-dir --timeout=120 --retries=10 mlflow psycopg2-binary

EXPOSE 5000

CMD ["mlflow", "server", \
    "--backend-store-uri", "postgresql://airflow:airflow@postgres:5432/mlflow", \
    "--default-artifact-root", "/mlruns", \
    "--host", "0.0.0.0", \
    "--port", "5000"]
