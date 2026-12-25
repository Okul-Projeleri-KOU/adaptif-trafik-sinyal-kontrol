#!/bin/bash
# 4 topic'i olusturur, zaten varsa dokunmaz
set -e
BS="${KAFKA_BOOTSTRAP:-kafka:9092}"
PARTS="${TOPIC_PARTITIONS:-3}"
KT=/opt/kafka/bin/kafka-topics.sh

for t in traffic.raw.junction traffic.metrics.windowed traffic.control.commands traffic.control.decisions; do
  $KT --bootstrap-server "$BS" --create --if-not-exists --topic "$t" --partitions "$PARTS" --replication-factor 1
done

echo "topicler:"
$KT --bootstrap-server "$BS" --list
