FROM apache/spark:3.5.0

# Switch to root to install deps and jars
USER root

# Install Python + pip
RUN apt-get update && \
    apt-get install -y python3 python3-pip && \
    rm -rf /var/lib/apt/lists/*

# Make python3 default
RUN ln -s /usr/bin/python3 /usr/bin/python

# Install Python deps
COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt


# Add connectors 
RUN apt-get update && apt-get install -y curl && \
    curl -fLo /opt/spark/jars/gcs-connector-hadoop3-latest.jar \
    https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar && \
    curl -fLo /opt/spark/jars/spark-bigquery-with-dependencies_2.12-0.36.1.jar \
    https://storage.googleapis.com/spark-lib/bigquery/spark-bigquery-with-dependencies_2.12-0.36.1.jar

# Set workdir
WORKDIR /app

# Back to spark user
USER spark

ENV PYTHONPATH=/app
