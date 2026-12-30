# Spark with the Kafka and Delta jars inside, so starting it needs no network
FROM apache/spark:4.2.1-scala2.13-java17-python3-ubuntu

USER root
RUN /opt/spark/bin/spark-submit \
      --conf spark.jars.ivy=/tmp/ivy \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1,io.delta:delta-spark_4.2_2.13:4.5.0 \
      --class org.apache.spark.examples.SparkPi \
      /opt/spark/examples/jars/spark-examples_2.13-4.2.1.jar 1 \
    && mkdir /opt/spark/extra-jars \
    && mv /tmp/ivy/jars/*.jar /opt/spark/extra-jars/
USER spark
