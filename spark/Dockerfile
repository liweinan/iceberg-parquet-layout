# Spark 4.1.4 plus the newest Iceberg runtime that publishes a jar for it.
# Iceberg 1.12.0 is the current release. It ships Spark 3.5, 4.0, and 4.1
# runtimes only. Spark 4.3.0 is newer, and loading the 4.1 runtime into it
# fails at CREATE TABLE: Spark 4.2 turned View into a class, so Iceberg's
# SparkView no longer links. Stay on 4.1.4, the latest 4.1 patch.
#
# Build-time proxy is optional. Runtime proxy is cleared in docker-compose.yml
# so the AWS client does not send s3://warehouse to an HTTP proxy.
#
#   docker compose build --build-arg HTTP_PROXY=http://host.docker.internal:7890

ARG HTTP_PROXY
ARG HTTPS_PROXY
ARG NO_PROXY=localhost,127.0.0.1

FROM apache/spark:4.1.4-java17

ARG HTTP_PROXY
ARG HTTPS_PROXY
ARG NO_PROXY
ARG ICEBERG_VERSION=1.12.0
ARG HADOOP_VERSION=3.4.2
ARG AWS_SDK_V2_BUNDLE_VERSION=2.29.52
ARG S3_ANALYTICS_ACCELERATOR_VERSION=1.2.1

ENV http_proxy=${HTTP_PROXY} \
    https_proxy=${HTTPS_PROXY} \
    HTTP_PROXY=${HTTP_PROXY} \
    HTTPS_PROXY=${HTTPS_PROXY} \
    NO_PROXY=${NO_PROXY} \
    no_proxy=${NO_PROXY} \
    ICEBERG_VERSION=${ICEBERG_VERSION} \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3

USER root

# The Spark base image ships CPython on the python3 tag. spark-submit of a
# .py file needs python3 on PATH. curl fetches the Iceberg and S3A jars.
RUN set -eux; \
    if ! command -v python3 >/dev/null 2>&1 || ! command -v curl >/dev/null 2>&1; then \
      apt-get update; \
      apt-get install -y --no-install-recommends python3 curl ca-certificates; \
      rm -rf /var/lib/apt/lists/*; \
    fi; \
    if ! command -v python >/dev/null 2>&1; then \
      ln -sf "$(command -v python3)" /usr/bin/python; \
    fi

# iceberg-spark-runtime brings the SparkCatalog and the Parquet writer.
# iceberg-aws-bundle brings S3FileIO. HadoopCatalog still calls
# FileSystem.get on the warehouse scheme before any table exists, and the
# Spark image's Hadoop client does not include S3A, so hadoop-aws is here
# only for that namespace mkdir. Hadoop 3.4.2 is the version Spark 4.1.4
# ships. Its S3A client uses AWS SDK v2 (bundle 2.29.52), not the v1
# aws-java-sdk-bundle the Spark 3.5 image needed. The Iceberg bundle shades
# its own SDK, so the two jars do not share classes.
RUN set -eux; \
    SPARK_JARS="/opt/spark/jars"; \
    BASE="https://repo1.maven.org/maven2"; \
    curl -fsSL -o "${SPARK_JARS}/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar" \
      "${BASE}/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar"; \
    curl -fsSL -o "${SPARK_JARS}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
      "${BASE}/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar"; \
    curl -fsSL -o "${SPARK_JARS}/hadoop-aws-${HADOOP_VERSION}.jar" \
      "${BASE}/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar"; \
    curl -fsSL -o "${SPARK_JARS}/bundle-${AWS_SDK_V2_BUNDLE_VERSION}.jar" \
      "${BASE}/software/amazon/awssdk/bundle/${AWS_SDK_V2_BUNDLE_VERSION}/bundle-${AWS_SDK_V2_BUNDLE_VERSION}.jar"; \
    curl -fsSL -o "${SPARK_JARS}/analyticsaccelerator-s3-${S3_ANALYTICS_ACCELERATOR_VERSION}.jar" \
      "${BASE}/software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/${S3_ANALYTICS_ACCELERATOR_VERSION}/analyticsaccelerator-s3-${S3_ANALYTICS_ACCELERATOR_VERSION}.jar"

COPY conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY jobs/ /opt/jobs/

# spark-submit reads spark-defaults.conf, including spark.driver.memory,
# before it starts the JVM. Jobs are launched with spark-submit from
# keep-alive.sh or run_pipeline.sh. The image itself stays up so a shell
# or spark-sql can be exec'd after a job finishes.
RUN chown -R spark:spark /opt/spark/conf /opt/jobs

USER spark
WORKDIR /opt/jobs
ENTRYPOINT ["bash", "/opt/jobs/keep-alive.sh"]
