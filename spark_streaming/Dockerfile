# Spark Structured Streaming isi. Build context = repo koku:
#   docker build -f spark_streaming/Dockerfile .
# streaming_job.py PROJECT_ROOT'u dosya konumundan buldugu icin paket /opt/spark_streaming'de durur.
FROM apache/spark:3.5.3-python3

USER root
COPY spark_streaming/requirements.txt /tmp/spark-requirements.txt
# pyspark imajda hazir gelir, tekrar kurulmaz.
# Imajdaki pip 20 manylinux_2_28 wheel'lerini taniyamaz (confluent-kafka kaynaktan derlenmeye calisir):
# once pip guncellenir, sonra 'python3 -m pip' ile kurulur ('pip3' hala eski pip'i cagirir).
RUN grep -v '^pyspark' /tmp/spark-requirements.txt > /tmp/req.txt \
    && python3 -m pip install --no-cache-dir --default-timeout=120 --retries 5 --upgrade pip \
    && python3 -m pip install --no-cache-dir --default-timeout=120 --retries 5 -r /tmp/req.txt

COPY spark_streaming /opt/spark_streaming
COPY configs /opt/configs
COPY sumo/network/lane_map.json /opt/sumo/network/lane_map.json
RUN mkdir -p /tmp/ivy /tmp/spark-checkpoints && chown -R spark:spark /tmp/ivy /tmp/spark-checkpoints /opt/spark_streaming
USER spark

# Kafka baglayicisi ilk acilista --packages ile indirilir; /tmp/ivy compose'ta volume (onbellek)
CMD ["/opt/spark/bin/spark-submit", \
     "--conf", "spark.jars.ivy=/tmp/ivy", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3", \
     "--driver-memory", "1g", \
     "/opt/spark_streaming/streaming_job.py", "--reset-checkpoint"]
