FROM apache/spark:3.5.0

USER root

RUN apt-get update && \
    apt-get install -y python3 python3-pip cron curl && \
    rm -rf /var/lib/apt/lists/*

RUN ln -sf /usr/bin/python3 /usr/bin/python

ENV PATH="/opt/spark/bin:${PATH}"

WORKDIR /app

COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt

RUN curl -fLo /opt/spark/jars/gcs-connector-hadoop3-latest.jar \
    https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar && \
    curl -fLo /opt/spark/jars/spark-bigquery-with-dependencies_2.12-0.36.1.jar \
    https://storage.googleapis.com/spark-lib/bigquery/spark-bigquery-with-dependencies_2.12-0.36.1.jar

COPY spark/pipeline/pipeline.py /app/spark/pipeline/pipeline.py
COPY crontab /etc/cron.d/crypto_pipeline

RUN touch /var/log/crypto_pipeline.log && chmod 666 /var/log/crypto_pipeline.log

RUN chmod 0644 /etc/cron.d/crypto_pipeline
RUN crontab /etc/cron.d/crypto_pipeline

USER spark
ENV PYTHONPATH=/app

CMD ["cron", "-f"]
