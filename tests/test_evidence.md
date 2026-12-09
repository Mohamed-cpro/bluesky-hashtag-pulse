# Test evidence

Project: Bluesky Hashtag Pulse (NiFi, Kafka, Spark Structured Streaming)
Save every screenshot in `tests/screenshots/` with the file name given below.
Each place marked **PUT SCREENSHOT HERE** has a ready image line under it. Until you add the file, the preview shows a broken image there.

## Summary

| # | Test | What it proves | Status | Screenshots |
|---|------|----------------|--------|-------------|
| 1 | Source | The first processor receives live data | Done | `07_source.png`, `08_provenance.png` |
| 2 | Filter | Matching and non-matching posts are routed correctly | Live numbers done, sample test to do | `02_filter.png`, `02b_sample_kafka.png`, `03_live_counters.png`, `03_live_canvas.png` |
| 3 | Kafka | The console consumer shows exactly what NiFi published | To do | `04_kafka.png`, `09_kafka_live.png` |
| 4 | End-to-end | A recording with a known record count gives the expected counts | To do | `06_endtoend.png`, `05_spark_sample.png` |
| 5 | Restart | The pipeline resumes after a restart | To do | `10_restart_before.png`, `11_restart_after.png`, `13_checkpoint_offsets.png` |
| 6 | Back-pressure | NiFi slows the source when a queue is full | To do | `12_backpressure.png` |

Filter rule used in all tests (`keep` in `RouteOnAttribute`, Routing Strategy `Route to Property name`):

```
${operation:equals('create'):and(${lang:equals('en'):or(${lang:equals('ar')})}):and(${text:toLower():contains('#ai'):or(${text:toLower():contains(' ai ')}):or(${text:toLower():contains('python')}):or(${text:toLower():contains('data science')}):or(${text:contains('ذكاء اصطناعي')})})}
```

Our own rule: keep only English and Arabic posts (`lang` is `en` or `ar`), because the keywords and the stop-word lists cover these two languages.

---

## Test 1: Source

**Goal:** show that `ConnectWebSocket` receives data from Bluesky Jetstream.

**Steps**
1. Start the group `Bluesky Live`.
2. Watch `ConnectWebSocket`: the `Out` counter rises.
3. Menu (top right), then **Data Provenance**: find `RECEIVE` events for `ConnectWebSocket`.
4. Open one event (the "i" icon), tab **Attributes**.

**Expected:** `RECEIVE` events appear, and `EvaluateJsonPath` shows `ATTRIBUTES_MODIFIED` with `text`, `lang` and `operation` filled in.

**Actual (observed):**
- `ConnectWebSocket` received 5,097 posts (3.02 MB) in a 5-minute window.
- Data Provenance showed `RECEIVE` events for `ConnectWebSocket` and `ATTRIBUTES_MODIFIED` events for `EvaluateJsonPath`.
- One event had `lang = en`, `operation = create` and the post text as attributes.

**Result:** PASS

**Evidence (screenshots):**

> 📸 **PUT SCREENSHOT HERE:** `07_source.png` : canvas of Bluesky Live with the counters rising

![Source test: canvas](screenshots/07_source.png)

> 📸 **PUT SCREENSHOT HERE:** `08_provenance.png` : Data Provenance: RECEIVE event and the Attributes tab (not the Content tab)

![Source test: provenance](screenshots/08_provenance.png)


---

## Test 2: Filter

**Goal:** show that a known sample is routed correctly, and report how many records are kept and dropped.

### 2a. Known sample (4 posts)

Create these 4 files in `fallback/replay/` (one JSON per file, one line each). Keep a copy in `tests/sample/`.

| File | Content | Expected |
|------|---------|----------|
| `t1.json` | `{"did":"did:plc:test","kind":"commit","commit":{"operation":"create","record":{"text":"I love python and data science","langs":["en"]}}}` | keep |
| `t2.json` | `{"did":"did:plc:test","kind":"commit","commit":{"operation":"create","record":{"text":"python is great for ai projects #ai","langs":["en"]}}}` | keep |
| `t3.json` | `{"did":"did:plc:test","kind":"commit","commit":{"operation":"create","record":{"text":"good morning everyone","langs":["en"]}}}` | dropped (no keyword) |
| `t4.json` | `{"did":"did:plc:test","kind":"commit","commit":{"operation":"create","record":{"text":"learning python today","langs":["ja"]}}}` | dropped (language is not en or ar) |

**Steps**
1. Stop all groups and reset Kafka and the counters (see `kafka/commands.md`, section 7).
2. Run the group `Bluesky Replay` only.

**Expected:** `GetFile` Out = 4, `kept_posts` = 2, `dropped_posts` = 2, and the Kafka topic has 2 messages (t1 and t2).

**Actual:** _fill in_

**Result:** _PASS / FAIL_

**Evidence (screenshots):**

> 📸 **PUT SCREENSHOT HERE:** `02_filter.png` : canvas after the 4-file sample: kept 2, dropped 2

![Filter test: sample](screenshots/02_filter.png)

> 📸 **PUT SCREENSHOT HERE:** `02b_sample_kafka.png` : console consumer showing only the 2 kept messages

![Filter test: Kafka messages](screenshots/02b_sample_kafka.png)

### 2b. Live run (observed)

| Measure | Value |
|---------|-------|
| Posts received by `RouteOnAttribute` (In) | 5,902 |
| Kept (`kept_posts`) | 24 |
| Dropped (`dropped_posts`) | 5.878 |
| Kept + dropped | 5,902 (equals In) |
| Share kept | 0.41% |
| Messages sent by `PublishKafka_2_6` | 24 (equals kept) |

**Result:** PASS. Every post leaves `RouteOnAttribute` by exactly one path, and every kept post reaches Kafka.

**Evidence (screenshots):**

> 📸 **PUT SCREENSHOT HERE:** `03_live_counters.png` : NiFi Counters page (kept_posts, dropped_posts, Messages Sent)

![Live run: counters](screenshots/03_live_counters.png)

> 📸 **PUT SCREENSHOT HERE:** `03_live_canvas.png` : Bluesky Live canvas with In/Out numbers

![Live run: canvas](screenshots/03_live_canvas.png)


---

## Test 3: Kafka

**Goal:** show that the console consumer shows exactly the messages NiFi published.

**Steps**
1. Reset Kafka, `checkpoints` and the NiFi counters.
2. Run `Bluesky Live` until `kept_posts` is between 15 and 30, then stop it.
3. Read the topic:
   ```
   docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --topic bluesky-posts --bootstrap-server localhost:9092 --from-beginning
   ```
4. Count the messages:
   ```
   docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --topic bluesky-posts --bootstrap-server localhost:9092 --from-beginning --timeout-ms 5000 | find /c /v ""
   ```

**Expected:** each message is `{"text":"...","lang":"..."}` with no user identifier, and the count equals `kept_posts` and the `PublishKafka_2_6` "Messages Sent" counter.

**Actual:** _fill in: kept_posts = __, Messages Sent = __, consumer count = ___

**Result:** _PASS / FAIL_

**Evidence (screenshots):**

> 📸 **PUT SCREENSHOT HERE:** `04_kafka.png` : terminal with the console consumer output (no user ids)

![Kafka test: consumer output](screenshots/04_kafka.png)

> 📸 **PUT SCREENSHOT HERE:** `09_kafka_live.png` : message count next to the NiFi counters (kept_posts = Messages Sent = count)

![Kafka test: counts match](screenshots/kafka test number of messages in vs and nifi at the same time)


---

## Test 4: End-to-end (saved recording)

**Goal:** feed a saved fallback recording with a known number of records and check the expected counts.

**Steps**
1. Record: run `Bluesky Record` until `fallback/recorded` holds about 500 files, then stop it.
2. Count the files (this is N):
   ```
   dir fallback\recorded /b | find /c /v ""
   ```
3. Stop all groups, reset Kafka, `checkpoints` and the counters. Empty `fallback\replay`, then copy the recording:
   ```
   del /q fallback\replay\*
   xcopy fallback\recorded\* fallback\replay\ /Y
   ```
4. Run `Bluesky Replay` only. Read `kept_posts` (K) and `dropped_posts`.
5. Count the Kafka messages (command in Test 3).
6. Run Spark:
   ```
   spark\run_spark.bat
   ```

**Expected:** N files in, K kept, N - K dropped, K messages in Kafka, and Spark prints the top 10 words per 1-minute window.

**Actual:** _fill in: N = __, K = __, dropped = __, Kafka count = ___

**Result:** _PASS / FAIL_

**Evidence (screenshots):**

> 📸 **PUT SCREENSHOT HERE:** `06_endtoend.png` : N files in, K kept, K in Kafka (counters and the count command)

![End-to-end: counts](screenshots/06_endtoend.png)

> 📸 **PUT SCREENSHOT HERE:** `05_spark_sample.png` : Spark console: top 10 words per window

![End-to-end: Spark output](screenshots/05_spark_sample.png)


---

## Test 5: Restart

**Goal:** stop and restart NiFi and the Spark query (same `checkpointLocation`) and show how the pipeline resumes.

**Steps**
1. Run `Bluesky Live` and Spark together until results appear. Note the Kafka message count (before) and take a screenshot of the Spark output.
2. Stop Spark with `Ctrl+C`.
3. Restart NiFi:
   ```
   docker compose stop nifi
   docker compose start nifi
   ```
4. When NiFi is back, enable the controller services (SSL first, then the WebSocket client) and start `Bluesky Live`.
5. Start Spark again without deleting `checkpoints`:
   ```
   spark\run_spark.bat
   ```

**Expected:** Spark resumes from the offsets stored in `checkpoints/bluesky` and processes the messages sent while it was stopped. Some messages may appear twice.

**Explanation of duplicates:** `PublishKafka_2_6` delivers at least once, so a message can be sent again after a restart. Spark can also re-run the last unfinished batch, because the checkpoint is written after a batch finishes.

**Actual:** _fill in_

**Result:** _PASS / FAIL_

**Evidence (screenshots):**

> 📸 **PUT SCREENSHOT HERE:** `10_restart_before.png` : Spark output and Kafka count before the restart

![Restart: before](screenshots\Restart/10_spark_restart_before.png)

> 📸 **PUT SCREENSHOT HERE:** `11_restart_after.png` : Spark output after the restart with the same checkpoint

![Restart: after](screenshots/Restart/sparkk%203%20after%20restart.PNG)

> 📸 **PUT SCREENSHOT HERE:** `13_checkpoint_offsets.png` : the folder checkpoints/bluesky/offsets

![Restart: checkpoint offsets](screenshots/Restart/فولدر%20checkpoints-bluesky-offsets.PNG)


---

## Test 6: Back-pressure

**Goal:** show what NiFi does when a downstream processor stops and the queue is full.

**Steps**
1. Stop all groups.
2. In `Bluesky Live`, open the settings of the connection `fields` (between `EvaluateJsonPath` and `RouteOnAttribute`) and set **Back Pressure Object Threshold** to `10`.
3. Stop `RouteOnAttribute`.
4. Start `ConnectWebSocket` and `EvaluateJsonPath`.
5. Watch the queue on `fields`.

**Expected:** the queue fills up to 10 and turns red. `EvaluateJsonPath` stops sending, its own input queue fills, and `ConnectWebSocket` is slowed or stopped. No data is lost, it waits upstream.

6. Restore the threshold to `10000` and start `RouteOnAttribute`. The queue drains.

**Actual:** _fill in_

**Result:** _PASS / FAIL_

**Evidence (screenshots):**

> 📸 **PUT SCREENSHOT HERE:** `12_backpressure.png` : the red full queue on the connection `fields` and the stopped processors

![Back-pressure test](screenshots/12_backpressure.png)


---

## Data protection check

- [ ] No user DID or handle appears in any Kafka message (only `text` and `lang`).
- [ ] No screenshot shows a user identifier. The Data Provenance **Content** tab shows the raw post with a DID, so do not screenshot it. Screenshot only the **Attributes** tab.
- [ ] Spark prints only aggregates (words and counts).
