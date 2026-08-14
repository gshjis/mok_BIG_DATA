FROM apache/airflow:2.10.5-python3.12

# The ingestion DAG uses the MinIO Python SDK at runtime.
USER airflow

RUN pip install --no-cache-dir minio==7.2.20

# The Spark cleaning DAG invokes spark-submit from the Airflow container.
USER root

# Spark startup scripts need a JVM and the `ps` utility.
RUN apt-get update \
    && apt-get install -y --no-install-recommends procps openjdk-17-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

RUN mkdir -p /opt/spark \
    && curl -fL https://archive.apache.org/dist/spark/spark-3.5.3/spark-3.5.3-bin-hadoop3.tgz \
       | tar -xz --strip-components=1 -C /opt/spark

# Keep the S3A dependencies available to the Spark driver in Airflow too.
RUN curl -fL \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      -o /opt/spark/jars/hadoop-aws-3.3.4.jar \
    && curl -fL \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar

ENV SPARK_HOME=/opt/spark
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${SPARK_HOME}/bin:${PATH}"

USER airflow
