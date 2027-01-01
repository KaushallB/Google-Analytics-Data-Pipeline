FROM apache/airflow:3.4.1-python3.12

COPY requirements-airflow.txt /requirements-airflow.txt
COPY requirements-dbt.txt /requirements-dbt.txt

RUN AIRFLOW_PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')" \
    && pip install --no-cache-dir \
        --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-${AIRFLOW_PYTHON_VERSION}.txt" \
        -r /requirements-airflow.txt \
    && python -m venv /home/airflow/.local/dbt-venv \
    && /home/airflow/.local/dbt-venv/bin/pip install --no-cache-dir \
        -r /requirements-dbt.txt
