# Bluesky Hashtag Pulse: Architecture

See also `docs/architecture.png`, a large picture of the same pipeline (open it directly to zoom).

## 1. End-to-end diagram (live pipeline)

```mermaid
%%{init: {"theme":"base","themeVariables":{"fontSize":"22px"},"flowchart":{"nodeSpacing":50,"rankSpacing":60,"padding":20,"htmlLabels":true}}}%%
flowchart TB
    A["<b>Bluesky Jetstream</b><br/>public WebSocket (wss)"]
    A -->|JSON posts| B1

    subgraph B["<b>Apache NiFi 1.28.1 (Docker)</b> - group Bluesky Live"]
      direction TB
      B1["<b>ConnectWebSocket</b><br/>JettyWebSocketClient + SSL"] --> B2["<b>EvaluateJsonPath</b><br/>text, lang, operation"]
      B2 --> B3["<b>RouteOnAttribute</b><br/>keep / unmatched"]
      B3 -->|keep| B4["<b>UpdateCounter</b><br/>kept_posts"]
      B3 -->|unmatched| X["<b>UpdateCounter</b><br/>dropped_posts"]
      B4 --> B5["<b>AttributesToJSON</b><br/>text, lang only"]
      B5 --> B6["<b>PublishKafka_2_6</b><br/>kafka:29092"]
    end

    B6 -->|one JSON per message| C[("<b>Apache Kafka 3.8.0 (Docker)</b><br/>topic: bluesky-posts")]
    C -->|readStream| D1

    subgraph D["<b>Spark 3.5.10 Structured Streaming</b> - local mode"]
      direction TB
      D1["<b>from_json</b><br/>explicit schema"] --> D2["<b>split words</b><br/>remove stop words"]
      D2 --> D3["<b>watermark 2 min</b><br/>1-minute window count"]
      D3 --> D4["<b>top 10 per window</b>"]
    end

    D4 --> E["<b>Console output</b>"]

    style A fill:#dbeafe,stroke:#1d4ed8,stroke-width:2px
    style C fill:#ffedd5,stroke:#c2410c,stroke-width:2px
    style E fill:#e2e8f0,stroke:#334155,stroke-width:2px
    style X fill:#fef2f2,stroke:#b91c1c,stroke-width:2px
    style B fill:#ecfdf5,stroke:#047857,stroke-width:2px
    style D fill:#fef9c3,stroke:#a16207,stroke-width:2px
```

## 2. NiFi groups

| Group | Purpose | Flow |
|-------|---------|------|
| **Bluesky Live** | The real pipeline | ConnectWebSocket, EvaluateJsonPath, RouteOnAttribute, (keep) UpdateCounter, AttributesToJSON, PublishKafka_2_6; (unmatched) UpdateCounter |
| **Bluesky Record** | Saves live posts to files | ConnectWebSocket, PutFile (`/data/fallback/recorded`, max 500 files) |
| **Bluesky Replay** | Offline fallback | GetFile (`/data/fallback/replay`), ControlRate, EvaluateJsonPath, RouteOnAttribute, ..., PublishKafka_2_6 |

Run only one group at a time, otherwise Kafka receives duplicates.

```mermaid
flowchart LR
    R1[Bluesky Record<br/>ConnectWebSocket + PutFile] --> F1[(fallback/recorded)]
    F1 -->|copy| F2[(fallback/replay)]
    F2 --> R2[Bluesky Replay<br/>GetFile + ControlRate<br/>then the same filter chain] --> K[(Kafka topic)]
```

`GetFile` deletes the files it reads, so the recording stays in `recorded` and a copy is replayed from `replay`.

## 3. Network and ports

| Component | Runs in | Address |
|-----------|---------|---------|
| NiFi UI | Docker | https://localhost:8443/nifi |
| Kafka UI | Docker | http://localhost:8080 |
| Kafka (for NiFi, inside Docker) | Docker network | `kafka:29092` |
| Kafka (for Spark and the terminal) | published port | `localhost:9092` |
| Spark | Windows host, `local[*]` | Spark UI http://localhost:4040 |

NiFi runs inside Docker and reaches the broker by its container name. Spark runs on Windows and uses the published port. Both listeners are defined in `docker-compose.yml`. The folder `./fallback` is mounted in NiFi as `/data/fallback`.

## 4. Stage by stage

### Stage 1: Source
- **Bluesky Jetstream** streams public posts as JSON over a WebSocket. No account or key.
- URI: `wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post`
- `wss://` needs an SSL Context Service (Java truststore `cacerts`, type JKS) on the WebSocket client.

### Stage 2: NiFi ingestion and filtering (group Bluesky Live)

| Processor | Key settings | Relationship used |
|-----------|--------------|-------------------|
| ConnectWebSocket | client service `JettyWebSocketClient`, client id `bluesky1` | `text message` |
| EvaluateJsonPath | Destination `flowfile-attribute`; `text`=`$.commit.record.text`, `lang`=`$.commit.record.langs[0]`, `operation`=`$.commit.operation` | `matched` |
| RouteOnAttribute | Routing Strategy `Route to Property name`, property `keep` | `keep`, `unmatched` |
| UpdateCounter (kept) | counter `kept_posts`, delta 1 | `success` |
| UpdateCounter (dropped) | counter `dropped_posts`, delta 1 | `success` (terminated) |
| AttributesToJSON | Attributes List `text,lang`, Destination `flowfile-content`, core attributes off | `success` |
| PublishKafka_2_6 | brokers `kafka:29092`, topic `bluesky-posts` | none (terminated) |

**Filter rule (`keep`):**
```
${operation:equals('create'):and(${lang:equals('en'):or(${lang:equals('ar')})}):and(${text:toLower():contains('#ai'):or(${text:toLower():contains(' ai ')}):or(${text:toLower():contains('python')}):or(${text:toLower():contains('data science')}):or(${text:contains('ذكاء اصطناعي')})})}
```
The post must be new (`operation = create`), written in English or Arabic, and contain `#ai`, ` ai `, `python`, `data science` or `ذكاء اصطناعي`.

**Our own rule:** keep only English and Arabic posts, because our keywords and stop-word lists cover these two languages.

**Kept vs dropped (live run):** 4,840 received, 18 kept (0.37 %), 4,822 dropped, 18 messages sent to Kafka. Every post leaves `RouteOnAttribute` by exactly one path (kept + dropped = In).

**Privacy:** `AttributesToJSON` writes only `text` and `lang`, so the user DID and other identifiers never reach Kafka.

### Stage 3: Kafka
- Topic `bluesky-posts`, one broker (KRaft mode, no ZooKeeper), one JSON per message: `{"text":"...","lang":"en"}`.
- Verified with the console consumer (`kafka/commands.md`).

### Stage 4: Spark Structured Streaming (`spark/bluesky_spark.py`)
1. `readStream` from Kafka with `startingOffsets` set on purpose (`earliest`).
2. Parse `value` with `from_json` and an explicit schema (`text`, `lang`).
3. Lowercase, split into words, drop English and Arabic stop words and words shorter than 3 characters.
4. Event time = Kafka `timestamp`; watermark 2 minutes.
5. Count words per **1-minute window**.
6. Print the **top 10** per window with `foreachBatch`, output mode `update`, every 10 seconds.
7. `checkpointLocation = checkpoints/bluesky` (needed for the restart test).

Run: `spark\run_spark.bat`, which calls `spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10 spark/bluesky_spark.py`

## 5. Versions

| Component | Version |
|-----------|---------|
| Java | JDK 21 |
| NiFi | 1.28.1 (Docker) |
| Kafka | 3.8.0 (Docker, KRaft) |
| Spark / Scala | 3.5.10 / 2.12 |
| Python / PySpark | 3.10 / 3.5.10 |
| Windows extras | `winutils.exe`, `hadoop.dll` (Hadoop 3.3.x) |

## 6. Tests

| Test | Evidence |
|------|----------|
| Source | `RECEIVE` events and counters on `ConnectWebSocket` |
| Filter | known 4-post sample gives 2 kept and 2 dropped; live counters |
| Kafka | console consumer matches what NiFi published |
| End-to-end | recording with N files gives K kept, K Kafka messages and the Spark counts |
| Restart | restart NiFi and Spark with the same checkpoint, explain duplicates |
| Back-pressure | small queue threshold, stop `RouteOnAttribute`, start the source |

Details and screenshots: `tests/test_evidence.md`.

## 7. Start-up order
Docker Desktop, then `docker compose up -d`, enable the NiFi controller services (SSL first, then the WebSocket client), start the group Bluesky Live, check Kafka with the console consumer, then run Spark.
