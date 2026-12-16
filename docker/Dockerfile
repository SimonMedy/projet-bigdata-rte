FROM jupyter/pyspark-notebook:latest

RUN pip install --no-cache-dir kafka-python==2.3.3 requests hdfs==2.7.3 plotly

USER root
RUN VERSIONS=$(ls "${SPARK_HOME}/jars" | sed -n 's/^spark-core_\([0-9.]*\)-\([0-9.]*\)\.jar$/\1 \2/p') \
 && SCALA_VERSION=${VERSIONS% *} && SPARK_VERSION=${VERSIONS#* } \
 && test -n "${SCALA_VERSION}" && test -n "${SPARK_VERSION}" \
 && echo "spark.jars.packages org.apache.spark:spark-sql-kafka-0-10_${SCALA_VERSION}:${SPARK_VERSION}" >> "${SPARK_HOME}/conf/spark-defaults.conf" \
 && echo "spark.sql.session.timeZone Europe/Paris" >> "${SPARK_HOME}/conf/spark-defaults.conf"
USER ${NB_UID}

RUN export PYTHONPATH="${SPARK_HOME}/python:$(ls ${SPARK_HOME}/python/lib/py4j-*-src.zip)" \
 && python -c "from pyspark.sql import SparkSession; SparkSession.builder.master('local[1]').getOrCreate().stop()"
