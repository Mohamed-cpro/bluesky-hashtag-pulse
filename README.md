# Bluesky Hashtag Pulse

Real-time data pipeline: **Bluesky Jetstream → Apache NiFi → Apache Kafka → Spark Structured Streaming → Console**

NiFi collects live posts from the Bluesky social network and keeps only posts about chosen topics. It publishes them to a Kafka topic, one JSON record per message. Spark reads the topic and prints the top 10 most frequent words in every 1-minute window.

## Team

| # | Name | Role |
|---|------|------|
| 1 |  | Team Lead and Architecture |
| 2 |  | NiFi Ingestion |
| 3 |  | NiFi Filtering |
| 4 |  | Kafka Publisher |
| 5 |  | Spark Streaming |
| 6 |  | Testing and Fallback |
| 7 |  | Documentation, Demo and Q&A |

**Team ID:** ______

## Architecture

![Architecture](docs/architecture.png)

```
Bluesky Jetstream (wss WebSocket)
   -> NiFi: ConnectWebSocket -> EvaluateJsonPath -> RouteOnAttribute
            keep      -> UpdateCounter (kept_posts)    -> AttributesToJSON -> PublishKafka_2_6
            unmatched -> UpdateCounter (dropped_posts)
   -> Kafka topic "bluesky-posts"
   -> Spark: from_json -> split words -> remove stop words -> 1-minute window -> top 10
   -> Console
```

## Versions

| Component | Version |
|-----------|---------|
| Java | JDK 21 (Temurin 21.0.13), `JAVA_HOME` set |
| Apache NiFi | 1.28.1 (Docker) |
| Apache Kafka | 3.8.0, one broker, KRaft mode (Docker) |
| Apache Spark | 3.5.10, `local[*]` mode |
| Scala | 2.12 |
| Python / PySpark | 3.10 / 3.5.10 |
| Kafka connector | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10` |
| Windows only | `winutils.exe` and `hadoop.dll` (Hadoop 3.3.x) in `D:\hadoop\bin`, `HADOOP_HOME=D:\hadoop` |

Spark 3.2.x does not support Java 21. If you use another Spark version, change the connector version to match it.

## Project structure

```
bluesky-hashtag-pulse/
  README.md
  docker-compose.yml          Kafka, Kafka UI and NiFi
  nifi/
    flow_live.json            group "Bluesky Live"
    flow_record.json          group "Bluesky Record"
    flow_replay.json          group "Bluesky Replay"
    screenshots/
  kafka/
    commands.md               topic creation, consumer and count commands
  spark/
    bluesky_spark.py          the streaming job
    run_spark.bat / .sh       run scripts
    test_kafka.py             connector smoke test
  fallback/
    recorded/                 files written by "Bluesky Record"
    replay/                   files read by "Bluesky Replay"
  tests/
    test_evidence.md
    screenshots/
  docs/
    architecture.png
    problems_log.md
  checkpoints/                Spark checkpoint (git-ignored)
```

## NiFi groups

| Group | Purpose | Flow |
|-------|---------|------|
| **Bluesky Live** | The real pipeline | `ConnectWebSocket → EvaluateJsonPath → RouteOnAttribute → (keep) UpdateCounter → AttributesToJSON → PublishKafka_2_6`, and `(unmatched) → UpdateCounter` |
| **Bluesky Record** | Saves live posts to files | `ConnectWebSocket → PutFile` (`/data/fallback/recorded`, max 500 files) |
| **Bluesky Replay** | Fallback when the internet or Jetstream is down | `GetFile → ControlRate → EvaluateJsonPath → RouteOnAttribute → ... → PublishKafka_2_6` |

Run only one group at a time, otherwise Kafka receives duplicates.

### Key settings

| Processor | Setting | Value |
|-----------|---------|-------|
| WebSocket client service | WebSocket URI | `wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post` |
| WebSocket client service | SSL Context Service | truststore `cacerts` (type JKS, password `changeit`) |
| `EvaluateJsonPath` | Destination | `flowfile-attribute` |
| `EvaluateJsonPath` | `text` / `lang` / `operation` | `$.commit.record.text` / `$.commit.record.langs[0]` / `$.commit.operation` |
| `RouteOnAttribute` | Routing Strategy | `Route to Property name` |
| `AttributesToJSON` | Attributes List / Destination | `text,lang` / `flowfile-content` |
| `PublishKafka_2_6` | Kafka Brokers / Topic Name | `kafka:29092` / `bluesky-posts` |

Controller services (SSL service first, then the WebSocket client) must be enabled after every NiFi restart.

### Filtering

`keep` rule in `RouteOnAttribute`:

```
${operation:equals('create'):and(${lang:equals('en'):or(${lang:equals('ar')})}):and(${text:toLower():contains('#ai'):or(${text:toLower():contains(' ai ')}):or(${text:toLower():contains('python')}):or(${text:toLower():contains('data science')}):or(${text:contains('ذكاء اصطناعي')})})}
```

| Rule | Why |
|------|-----|
| `operation = create` | Only new posts. Delete events have no text. |
| Keywords: `#ai`, ` ai `, `python`, `data science`, `ذكاء اصطناعي` | The topics we follow. `#ai` and ` ai ` avoid matching words like "said" or "email". |
| **Our own rule:** `lang` is `en` or `ar` | Our keywords and stop-word lists cover these two languages, so other languages would only add noise. |

**Kept and dropped** (live run, from the NiFi Counters page):
| Measure | Value |
|---------|-------|
| Posts received by `RouteOnAttribute` (In) | 5,902 |
| Kept (`kept_posts`) | 24 |
| Dropped (`dropped_posts`) | 5.878 |
| Kept + dropped | 5,902 (equals In) |
| Share kept | 0.41% |
| Messages sent by `PublishKafka_2_6` | 24 (equals kept) |


## Setup

1. Install Java 21, Spark 3.5.10, Python 3.10, Docker Desktop, and (Windows) `winutils.exe` and `hadoop.dll`.
2. Set `JAVA_HOME`, `SPARK_HOME` (no spaces in the path, for example `D:\spark-3.5.10`) and `HADOOP_HOME`. Add `%SPARK_HOME%\bin` and `%HADOOP_HOME%\bin` to `Path`.
3. In `docker-compose.yml`, the `nifi` service needs this volume so recorded files appear on the PC:
   ```
   - ./fallback:/data/fallback
   ```
4. Check:
   ```
   java -version
   spark-submit --version
   ```

## Run the pipeline

Start order: **Docker → Kafka → NiFi → console consumer check → Spark**.

```
docker compose up -d
docker ps
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic bluesky-posts --bootstrap-server localhost:9092
```

1. Open https://localhost:8443/nifi (user `admin`, password from `docker-compose.yml`).
2. Enable the controller services (SSL service first, then the WebSocket client).
3. Start the group **Bluesky Live**.
4. Check Kafka: see `kafka/commands.md`.
5. Run Spark:
   ```
   spark\run_spark.bat
   ```
   or in Git Bash or WSL: `bash spark/run_spark.sh`

   The command inside is:
   ```
   spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10 spark/bluesky_spark.py
   ```
   `run_spark.bat clean` deletes the checkpoint first. Do not use `clean` for the restart test.

Stop everything with `docker compose stop`. Do not use `docker compose down -v`: it deletes the saved NiFi flow.

## Spark job

| Step | Detail |
|------|--------|
| Read | `readStream` from Kafka, `startingOffsets = earliest` |
| Parse | `from_json` with an explicit schema (`text`, `lang`) |
| Clean | lowercase, split into words, remove English and Arabic stop words and words shorter than 3 characters |
| Window | Kafka `timestamp` as event time, watermark 2 minutes, 1-minute window |
| Output | top 10 words per window, `foreachBatch`, output mode `update`, every 10 seconds |
| Restart | `checkpointLocation = checkpoints/bluesky` |

## Fallback (no internet or Jetstream down)

1. Run **Bluesky Record** until about 500 files are in `fallback/recorded`, then stop it.
2. Copy them: `xcopy fallback\recorded\* fallback\replay\ /Y`
3. Run **Bluesky Replay** instead of Bluesky Live. Everything after the source is the same.

`GetFile` deletes the files it reads, so keep the recording in `fallback/recorded` and copy it to `fallback/replay` each time.

## Tests

| Test | Section in `tests/test_evidence.md` |
|------|-------------------------------------|
| Source | Test 1 |
| Filter | Test 2 |
| Kafka | Test 3 |
| End-to-end | Test 4 |
| Restart | Test 5 |
| Back-pressure | Test 6 |

## Data protection

- Only the fields `text` and `lang` are sent to Kafka. The user DID and other identifiers are removed by `AttributesToJSON`.
- Spark prints aggregates only (words and counts).
- Screenshots must not show user identifiers.

## Useful commands

```
docker compose stop            # stop, keep data
docker compose start           # start again
docker compose restart nifi    # for the restart test
docker logs nifi --tail 30
```

## Troubleshooting

| Problem | Fix |
|---------|-----|
| NiFi page does not open | `docker ps`, then `docker compose start`. NiFi needs 1-3 minutes to start. |
| `ConnectWebSocket` invalid, "controller service is disabled" | Enable the SSL service, then the WebSocket client. |
| `HttpClient has no SslContextFactory, wss:// URIs are not supported` | Select the SSL Context Service in the WebSocket client service. |
| `spark-submit` runs the old Spark | Fix `SPARK_HOME` and `Path`, open a new terminal. |
| `UnsatisfiedLinkError ... NativeIO$Windows` | Install `winutils.exe` and `hadoop.dll` and set `HADOOP_HOME`. |
| Spark fails after recreating the topic | Delete the `checkpoints` folder. |
| NiFi cannot reach Kafka | Use `kafka:29092` in `PublishKafka_2_6`. |
| Jetstream down | Use the fallback. |
