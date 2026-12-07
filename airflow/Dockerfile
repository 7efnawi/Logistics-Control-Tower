# Logistics Control Tower — Custom Airflow Worker Image
# Based on apache/airflow:2.10.5 (Python 3.11)
# Adds: OpenJDK 17 (for PySpark), Microsoft ODBC Driver 18 + mssql-tools18 (sqlcmd),
#       unixodbc-dev, and Python packages from requirements.txt.
#
# Build:  docker build -t lct-airflow:2.10.5 -f airflow/Dockerfile .
# Context: repo root (so requirements.txt can be copied in).

ARG AIRFLOW_IMAGE=apache/airflow:2.10.5
FROM ${AIRFLOW_IMAGE}

# Airflow image already runs Python 3.11. Confirm the interpreter.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    AIRFLOW_HOME=/opt/airflow

# Switch to root to install system packages.
USER root

# Install OpenJDK 17 (required by PySpark 3.5; Spark 3.5 does NOT support Java 21+).
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        ca-certificates \
        curl \
        gnupg \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# Install Microsoft ODBC Driver 18 + mssql-tools18 (provides `sqlcmd`) + unixodbc-dev.
# This enables hourly_exceptions_dag.py (sqlcmd against Synapse Serverless SQL)
# and dbt-synapse/pyodbc inside the Airflow worker.
RUN mkdir -p /usr/share/keyrings \
    && curl -fsSL https://packages.microsoft.com/keys/microsoft.asc \
        | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg \
    && curl -fsSL https://packages.microsoft.com/config/debian/12/prod.list \
        > /etc/apt/sources.list.d/mssql-release.list \
    && apt-get update \
    && ACCEPT_EULA=Y apt-get install -y --no-install-recommends \
        msodbcsql18 \
        mssql-tools18 \
        unixodbc-dev \
    && rm -rf /var/lib/apt/lists/*

# Add sqlcmd to PATH for non-interactive shells.
ENV PATH="$PATH:/opt/mssql-tools18/bin"

# Return to the airflow user (non-root) before pip install (base image blocks root pip).
USER airflow

# Copy the team's pinned Python requirements into the image.
COPY --chown=airflow:root requirements.txt /tmp/requirements.txt

# Install Python packages from requirements.txt.
# Using --no-cache-dir to keep the image lean; Airflow's core dependencies
# are already present in the base image, so we only add the team's extras.
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r /tmp/requirements.txt \
    && rm -f /tmp/requirements.txt

WORKDIR /opt/airflow

# Healthcheck can reach python/pyspark/odbc tooling.
HEALTHCHECK CMD python -c "import pyspark; import delta; import dbt" || exit 1
