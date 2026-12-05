# Spark 3.5.5 plus the Iceberg runtime that talks to MinIO through S3FileIO.
# Build-time proxy is optional. Runtime proxy is cleared in docker-compose.yml
# so the AWS client does not send s3://warehouse to an HTTP proxy.
#
#   docker compose build --build-arg HTTP_PROXY=http://host.docker.internal:7890

ARG HTTP_PROXY
ARG HTTPS_PROXY
ARG NO_PROXY=localhost,127.0.0.1

FROM apache/spark:3.5.5-java17

ARG HTTP_PROXY
ARG HTTPS_PROXY
ARG NO_PROXY
ARG ICEBERG_VERSION=1.11.0
ARG HADOOP_VERSION=3.3.4
ARG AWS_SDK_BUNDLE_VERSION=1.12.262

ENV http_proxy=${HTTP_PROXY} \
    https_proxy=${HTTPS_PROXY} \
    HTTP_PROXY=${HTTP_PROXY} \
    HTTPS_PROXY=${HTTPS_PROXY} \
    NO_PROXY=${NO_PROXY} \
    no_proxy=${NO_PROXY} \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3

USER root

# The Spark base image does not always ship CPython. spark-submit of a .py
# file needs python3 on PATH. curl below fetches the Iceberg and S3A jars.
RUN set -eux; \
    if ! command -v python3 >/dev/null 2>&1 || ! command -v curl >/dev/null 2>&1; then \
      apt-get update; \
      apt-get install -y --no-install-recommends python3 curl ca-certificates; \
      rm -rf /var/lib/apt/lists/*; \
    fi; \
    ln -sf /usr/bin/python3 /usr/bin/python

# iceberg-spark-runtime brings the SparkCatalog and the Parquet writer.
# iceberg-aws-bundle brings S3FileIO. HadoopCatalog still calls
# FileSystem.get on the warehouse scheme before any table exists, and the
# Spark image has no S3 filesystem, so hadoop-aws is here only for that
# namespace mkdir. aws-java-sdk-bundle 1.12.262 is the SDK hadoop-aws 3.3.4
# was built against. The Iceberg bundle shades its own SDK, so the two jars
# do not share classes.
RUN set -eux; \
    SPARK_JARS="/opt/spark/jars"; \
    BASE="https://repo1.maven.org/maven2"; \
    curl -fsSL -o "${SPARK_JARS}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar" \
      "${BASE}/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar"; \
    curl -fsSL -o "${SPARK_JARS}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
      "${BASE}/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar"; \
    curl -fsSL -o "${SPARK_JARS}/hadoop-aws-${HADOOP_VERSION}.jar" \
      "${BASE}/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar"; \
    curl -fsSL -o "${SPARK_JARS}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
      "${BASE}/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar"

COPY conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY jobs/ /opt/jobs/

# spark-submit reads spark-defaults.conf, including spark.driver.memory,
# before it starts the JVM. Launching the jobs with plain python would make
# that setting easy to miss, so the image entrypoint is spark-submit itself.
RUN chown -R spark:spark /opt/spark/conf /opt/jobs

USER spark
WORKDIR /opt/jobs
ENTRYPOINT ["/opt/spark/bin/spark-submit"]
CMD ["/opt/jobs/write_monolith.py"]
