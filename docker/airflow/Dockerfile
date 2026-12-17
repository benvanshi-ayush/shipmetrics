FROM apache/airflow:3.4.1-python3.12

USER airflow

# Install ingestion runtime dependencies in Airflow's Python environment
RUN pip install --no-cache-dir \
    psycopg[binary]==3.3.10 \
    python-dotenv==1.2.4

# Isolate dbt-postgres in a dedicated virtualenv to avoid dependency conflicts with Airflow
RUN python -m venv /home/airflow/dbt-venv && \
    /home/airflow/dbt-venv/bin/pip install --no-cache-dir --upgrade pip && \
    /home/airflow/dbt-venv/bin/pip install --no-cache-dir \
    dbt-core==1.12.8 \
    dbt-postgres==1.11.0 \
    psycopg[binary]==3.3.10

ENV PATH="${PATH}:/home/airflow/dbt-venv/bin"
