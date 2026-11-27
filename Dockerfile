FROM apache/airflow:2.10.4-python3.12

WORKDIR /opt/airflow

RUN pip install --no-cache-dir python-dotenv duckdb pyarrow

COPY --chown=airflow:root . .

CMD ["python", "main.py"]