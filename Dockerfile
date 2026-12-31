
FROM apache/airflow:3.4.1

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends gzip \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

RUN curl -fsSL https://public.cdn.getdbt.com/fs/install/install.sh | sh -s -- --update

ENV PATH="/home/airflow/.local/bin:${PATH}"

RUN curl -LsSf https://dbc.columnar.tech/install.sh | sh

ENV PATH="/home/airflow/.local/bin:${PATH}"

RUN dbc install duckdb

COPY requirements-airflow.txt /requirements-airflow.txt

RUN pip install --no-cache-dir -r /requirements-airflow.txt
