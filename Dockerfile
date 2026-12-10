FROM apache/airflow:2.11.0-python3.11@sha256:6126ada380e94b4c0442fe72fee20d1d59e1ad10ff14398c4b75a606646ad26e
USER root
RUN python -m venv /opt/dbt-venv
COPY requirements.txt /tmp/dbt-requirements.txt
COPY requirements.lock /tmp/dbt-requirements.lock
RUN /opt/dbt-venv/bin/pip install --no-cache-dir --default-timeout=120 -r /tmp/dbt-requirements.txt -c /tmp/dbt-requirements.lock
USER airflow
RUN pip install --no-cache-dir "apache-airflow==2.11.0" "psycopg2-binary==2.9.10"
ENV PYTHONPATH=/opt/airflow/de2
ENV DBT_BIN=/opt/dbt-venv/bin/dbt
COPY --chown=airflow:root . /opt/airflow/de2
