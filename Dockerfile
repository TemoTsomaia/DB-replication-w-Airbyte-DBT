FROM apache/airflow:3.1.8

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt


COPY dbt-requirements.txt /dbt-requirements.txt


USER root
RUN mkdir -p /opt/dbt_venv && chown -R airflow:0 /opt/dbt_venv
USER airflow

RUN python -m venv /opt/dbt_venv \
    && /opt/dbt_venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/dbt_venv/bin/pip install --no-cache-dir -r /dbt-requirements.txt \
    && /opt/dbt_venv/bin/dbt --version
