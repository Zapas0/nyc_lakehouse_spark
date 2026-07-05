# Spark needs a JVM; Delta on Spark 3.5 supports Java 17.
FROM python:3.11-slim-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY src ./src
COPY seeds ./seeds
COPY dashboard ./dashboard

ENV PYTHONPATH=/app/src
ENV NYC_DATA_ROOT=/data
VOLUME ["/data"]

# Default: build the lakehouse. First run downloads the raw Parquet into the mounted volume.
CMD ["python", "-m", "nyc_lakehouse.pipeline"]
