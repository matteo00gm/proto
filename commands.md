# Create Topic
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic wikimedia.recentchange --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092

# Produce
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --topic demo_java --bootstrap-server localhost:9092

# Consume
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --topic demo_java --from-beginning --bootstrap-server localhost:9092

# Describe
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --describe --topic demo_java --bootstrap-server kafka:9092
