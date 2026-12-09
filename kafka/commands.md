# Kafka commands

Everything runs from the project folder (the one with `docker-compose.yml`).
Kafka runs in Docker as the container `kafka` (apache/kafka 3.8.0, KRaft mode, one broker).

## Topic

| Item | Value |
|------|-------|
| Topic name | `bluesky-posts` |
| Message format | one JSON per message: `{"text":"...","lang":"en"}` |
| Broker for NiFi (inside Docker) | `kafka:29092` |
| Broker for Spark and the terminal (on the PC) | `localhost:9092` |
| Web UI (Kafka UI) | http://localhost:8080 |

## 1. Start and check

```
docker compose up -d
docker ps
docker logs kafka --tail 30
```

## 2. Create the topic (hand-in command)

```
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic bluesky-posts --bootstrap-server localhost:9092
```

Add `--if-not-exists` to avoid the "already exists" error on re-runs.

## 3. List, describe, delete

```
docker exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
docker exec kafka /opt/kafka/bin/kafka-topics.sh --describe --topic bluesky-posts --bootstrap-server localhost:9092
docker exec kafka /opt/kafka/bin/kafka-topics.sh --delete --topic bluesky-posts --bootstrap-server localhost:9092
```

## 4. Read messages (console consumer, used for the Kafka test)

All messages from the start:
```
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --topic bluesky-posts --bootstrap-server localhost:9092 --from-beginning
```

Only new messages (live):
```
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --topic bluesky-posts --bootstrap-server localhost:9092
```

First 10 messages only:
```
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --topic bluesky-posts --bootstrap-server localhost:9092 --from-beginning --max-messages 10
```

Stop with `Ctrl+C`.

## 5. Count the messages in the topic (used for the end-to-end test)

```
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --topic bluesky-posts --bootstrap-server localhost:9092 --from-beginning --timeout-ms 5000 | find /c /v ""
```

The number printed is the number of messages. (No `-it` here, because the output is piped.)
On Linux or WSL, replace `find /c /v ""` with `wc -l`.

## 6. Send a test message by hand (optional)

```
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --topic bluesky-posts --bootstrap-server localhost:9092
```

Type one line, press Enter, then `Ctrl+C`:
```
{"text":"hello python","lang":"en"}
```

## 7. Reset between tests

Stop all NiFi groups and Spark first, then:
```
docker exec kafka /opt/kafka/bin/kafka-topics.sh --delete --topic bluesky-posts --bootstrap-server localhost:9092
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic bluesky-posts --bootstrap-server localhost:9092
rmdir /s /q checkpoints
```

If you recreate the topic you must also delete `checkpoints`, because the Spark checkpoint remembers the offsets of the old topic.

## 8. How Kafka is used in the pipeline

| Role | Who | Setting |
|------|-----|---------|
| Producer | NiFi `PublishKafka_2_6` | Brokers `kafka:29092`, Topic `bluesky-posts` |
| Consumer | Spark `readStream` | `kafka.bootstrap.servers=localhost:9092`, `subscribe=bluesky-posts` |
| Checkpoint | Spark | `checkpoints/bluesky` (stores the offsets for the restart test) |

Why two ports: NiFi runs inside Docker and reaches the broker by its container name (`kafka:29092`). Spark runs on Windows and uses the published port (`localhost:9092`). Both listeners are defined in `docker-compose.yml`.

## Troubleshooting

| Problem | Fix |
|---------|-----|
| `Topic already exists` | Not an error. Skip the create step. |
| `No such container: kafka` | Run `docker compose up -d` and check `docker ps`. |
| Consumer shows nothing | The topic is empty or NiFi is stopped. Check the `PublishKafka_2_6` counters in NiFi. |
| Spark fails after recreating the topic | Delete the `checkpoints` folder. |
| NiFi cannot reach Kafka | The broker in `PublishKafka_2_6` must be `kafka:29092`, not `localhost:9092`. |
