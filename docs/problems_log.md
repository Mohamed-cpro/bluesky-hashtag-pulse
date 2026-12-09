# Problems and solutions log

Problems we met while building the pipeline, with the cause and the fix. Add the date and the team member's name in the last column if your instructor asks for it.

## Environment (Java, Spark, Windows)

| # | Problem (what we saw) | Cause | Fix |
|---|-----------------------|-------|-----|
| 1 | `spark-submit --version` failed with `ExceptionInInitializerError` / `NoSuchMethodException: DirectByteBuffer.<init>` | Spark 3.2.4 does not support Java 21 | Upgraded to Spark 3.5.10 (Scala 2.12), which supports Java 21 |
| 2 | After installing Spark 3.5.10, `spark-submit` still ran the old version | `where spark-submit` and `spark-core_2.12-3.2.4.jar` showed `Path` and `SPARK_HOME` still pointed to `D:\spark` | Set `SPARK_HOME=D:\spark-3.5.10`, removed the old `D:\spark\bin` from `Path` |
| 3 | `spark-submit` not recognized | The `Path` entry had no `\bin`, and the terminal was opened before the change | Entry `D:\spark-3.5.10\bin`, then opened a new terminal |
| 4 | Spark folder path contained a space (`spark 3.5.10`) | Spaces in `SPARK_HOME` break Spark scripts on Windows | Moved the folder to `D:\spark-3.5.10` |
| 5 | `Missing application resource`, then `can't open file ... test_kafka.py` | The command had no script name, then the script was not in `spark\` | Gave the full command with the script path and created the file in `spark\` |
| 6 | Streaming query died with `UnsatisfiedLinkError: NativeIO$Windows.access0` when writing the checkpoint | Hadoop native files for Windows were missing or from a wrong version | Put `winutils.exe` and `hadoop.dll` (Hadoop 3.3.x) in `D:\hadoop\bin` and set `HADOOP_HOME=D:\hadoop` |
| 7 | `Failed to delete ... spark temp dir` errors at exit | Windows keeps the jar files locked when Spark stops | Harmless, ignored (appears after the job has finished) |

## Kafka

| # | Problem | Cause | Fix |
|---|---------|-------|-----|
| 8 | `Topic 'bluesky-posts' already exists` | The topic was created earlier | Not an error. Use `--if-not-exists` |
| 9 | Test messages and empty messages in the topic | Extra Enter presses in the console producer | Spark filters null text; the topic was deleted and recreated before the real tests |
| 10 | NiFi could not use `localhost:9092` | NiFi runs in Docker, so `localhost` is the NiFi container | Two listeners: `kafka:29092` for NiFi, `localhost:9092` for Spark |
| 11 | Spark failed after the topic was recreated | The checkpoint kept offsets of the old topic | Delete `checkpoints` whenever the topic is recreated |

## NiFi

| # | Problem | Cause | Fix |
|---|---------|-------|-----|
| 12 | `Exactly one JsonPath must be set if using destination of flowfile-content` | `EvaluateJsonPath` Destination was `flowfile-content` while we defined three paths | Destination = `flowfile-attribute` |
| 13 | `ConnectWebSocket`: controller service is disabled | The WebSocket client service was created but not enabled | Enable the SSL service first, then the WebSocket client |
| 14 | `HttpClient has no SslContextFactory, wss:// URIs are not supported` | Jetstream uses `wss://` and the client had no SSL service | Created `StandardRestrictedSSLContextService` with the Java truststore `/usr/lib/jvm/jre-11.0.25-bellsoft-x86_64/lib/security/cacerts` (JKS, password `changeit`) and selected it in the WebSocket client |
| 15 | `Unexpected token 'toLowerCase'` in `RouteOnAttribute` | Wrong function name in the expression language | Use `toLower()` |
| 16 | `Cannot automatically terminate 'unmatched' ... a Connection already exists` | A connection already used that relationship | Deleted the extra connection, then terminated the relationship |
| 17 | NiFi page did not open | The container had been stopped (log showed a SHUTDOWN request) | `docker compose start`, wait 1-3 minutes |
| 18 | Controller services disabled after every NiFi restart | Services do not start automatically | Enable them (SSL first) before starting the flow |
| 19 | Importing a flow definition created duplicate services marked Invalid | Each imported group brought its own copy of the services | Deleted the imported copy and kept the original flow; later imports select the existing enabled service |
| 20 | Counters showed `Out` about twice `In`, and `kept` equal to every post | A connection leaving `RouteOnAttribute` used the wrong relationship, so each post was copied to both paths | One relationship per arrow (`keep` and `unmatched`). Checked: kept 18 + dropped 4,822 = In 4,840 |
| 21 | Filter kept unrelated posts | `contains('ai')` also matches words like "said" and "email" | Use `#ai` and ` ai `, and `data science` instead of `data` |
| 22 | Needed the dropped count without freezing the flow | A Funnel with no output fills up and triggers back-pressure | Used `UpdateCounter` for `kept_posts` and `dropped_posts` |
| 23 | Recorded files disappeared after a replay | `GetFile` deletes the files it reads | Record into `fallback/recorded`, copy to `fallback/replay`, replay from there |
| 24 | Recorded files did not appear on the PC | The NiFi container had no folder mounted | Added `./fallback:/data/fallback` to the `nifi` service |

## What we would do differently

- Check versions first (Spark, Java, Scala) before installing anything.
- Name NiFi groups and connections from the start (`Live`, `Record`, `Replay`).
- Keep the Kafka topic and the Spark checkpoint reset commands in one place (`kafka/commands.md`).
