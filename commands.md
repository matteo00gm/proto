# Create Topic
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic wikimedia.recentchange --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092

# Produce
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --topic pulse_events --bootstrap-server localhost:9092

# Consume
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --topic pulse_events --from-beginning --bootstrap-server localhost:9092

# Describe
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --describe --topic pulse_events --bootstrap-server kafka:9092
