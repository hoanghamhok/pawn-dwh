# One image for every service: Airflow, plus the pipeline in a virtual environment of its own.
FROM apache/airflow:3.4.1-python3.12

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/venv /opt/pawn-dwh/data \
    && chown -R airflow:root /opt/venv /opt/pawn-dwh
ENV JAVA_HOME=/usr/lib/jvm/default-java
USER airflow
WORKDIR /opt/pawn-dwh

# Separate from Airflow's own libraries, so upgrading one can never break the other.
COPY --chown=airflow:root requirements.txt ./
RUN python -m venv /opt/venv && /opt/venv/bin/pip install --no-cache-dir -r requirements.txt

COPY --chown=airflow:root scripts/get_jdbc_driver.sh scripts/
RUN bash scripts/get_jdbc_driver.sh /opt/venv/jars
ENV JDBC_JAR=/opt/venv/jars/postgresql-42.7.15.jar

COPY --chown=airflow:root . .
