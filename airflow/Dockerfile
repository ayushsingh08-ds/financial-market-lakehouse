# ==============================================================================
# FINANCIAL MARKET LAKEHOUSE - CUSTOM AIRFLOW IMAGE
# ==============================================================================
# Base image: Official Apache Airflow 2.8.1 with Python 3.11
# ==============================================================================

FROM apache/airflow:2.8.1-python3.11

# Switch to airflow user to install packages cleanly
USER airflow

# Copy requirements file into the image
COPY requirements.txt /tmp/requirements.txt

# Install python dependencies without caching to keep image lean
RUN pip install --no-cache-dir -r /tmp/requirements.txt
