# Earthquake Alert Router | Amr Yasser

This guide covers the `amr-yasser` branch. It runs the complete pipeline locally and keeps manual simulations separate from USGS observations. The [original team guide](RUNBOOK.md) describes the earlier setup. Choose one setup per machine to avoid competing for the same Kafka port.

## Run the project

On an already prepared Windows machine, open **Live.cmd** in the repository root. The first startup can take several minutes. When the dashboard opens, leave the services running and close the command window if desired. Use **Stop.cmd** before moving the checkout or shutting down the computer. Startup after a reboot is manual.

| Action | What happens |
| --- | --- |
| [Live.cmd](../Live.cmd) | Starts the local services, checks Kafka topics, runs the USGS poller and launches the dashboard. |
| [Demo.cmd](../Demo.cmd) | Pauses the poller, drains queued work, replays the saved hour once, verifies counts and restores polling if the live monitor was active. |
| [Stop.cmd](../Stop.cmd) | Stops the inputs, Spark monitor, NiFi and Kafka. Preserves checkpoints, archives and results. |
| [Dashboard](http://127.0.0.1:8765/) | Shows the USGS and simulation views. Use this exact address for the local origin check. |
| [NiFi canvas](http://127.0.0.1:18080/nifi/) | Shows processors, queues, data provenance and bulletins. |
| [Spark Streaming](http://127.0.0.1:4040/StreamingQuery/) | Shows progress for the three streaming queries when port 4040 is free. |

Run only one launcher at a time. Append `--quiet` for a terminal run without opening a browser or pausing at the end. A standalone demo leaves Kafka and NiFi ready for another run. Use **Stop.cmd** when finished.

## Demonstration

1. Open **USGS live**. Select a recent event to see its coordinates, UTC time and depth. Use **+** to zoom toward it and **Reset** to restore the world view. Click a high alert to filter the list and map.
2. Select **Simulate event**. Use `Cairo test site`, latitude `30.04`, longitude `31.24`, depth `12` km and magnitude `4.5`. Click **Send to Kafka**. The dashboard changes to **Simulations**. Wait for Spark to display the new event and the simulated high alert.
3. Repeat with `2.5` and `0.8` to demonstrate MEDIUM and LOW. Filter by level, then return to **USGS live**. Simulations have unique IDs and use the submission time. They do not enter the live topic, live counts or NiFi archive.
4. Open **Demo.cmd**. Watch the console for `PASS | 7 earthquakes | LOW 6 | MEDIUM 1 | HIGH 0`. Inspect `results\Demo.csv` and the matching `quake-demo-…` archive directory. The saved input needs no USGS connection.
5. For a recovery demonstration, note the simulation count, run **Stop.cmd**, then **Live.cmd**. The count should be unchanged unless someone submitted another simulation. Live totals can grow as new events arrive.

The page refreshes every five seconds. Summary cards count all retained unique events for the selected source. The map and list show at most 500 recent events, and the table shows up to 100 recent window rows. Alerts are local dashboard and log entries. No emails, messages or public warnings are sent. The course thresholds are for demonstration and do not assess danger.

## What changed

```mermaid
flowchart LR
  U[USGS hourly feed] --> H[InvokeHTTP]
  F[Saved GeoJSON] --> G[GetFile]
  H --> S[SplitJson]
  G --> S
  S --> J[EvaluateJsonPath]
  J --> E[Filter Earthquakes]
  E --> D[DetectDuplicate]
  D --> R[RouteOnAttribute]
  R --> C[ControlRate]
  C --> A[UpdateAttribute]
  A --> P[PutFile]
  A --> K[PublishKafka_2_6]
  K --> T[Live or demo topic]
  M[Simulation form] --> B[Manual topic]
  T --> Q[Spark Structured Streaming]
  B --> Q
  Q --> V[SQLite and CSV]
  V --> W[Dashboard]
```

### Ingestion and flow control

The [enhanced template](../nifi/Quake_Router_Enhanced.xml) has 12 processors and 13 connections. The diagram shows the successful paths. Inspect `LogAttribute` and NiFi bulletins when a processor fails.

- `InvokeHTTP` polls the [USGS all_hour feed](https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson) every minute. `GetFile` is the alternative for the saved sample. The launcher keeps one input active at a time.
- `SplitJson` extracts each feature. `EvaluateJsonPath` extracts attributes, and the type filter accepts earthquakes. `DetectDuplicate` remembers IDs for two hours using a persistent cache on port 4557. Each demo uses its own ID prefix to avoid suppressing a later replay.
- `RouteOnAttribute` chooses the magnitude path. `ControlRate` limits throughput to 10 FlowFiles per second. Six connections around the rate, labeling, delivery and failure processors apply back pressure at 100 objects or 10 MB. These settings are adjustable local defaults.
- `UpdateAttribute` assigns `quake.level` and a filename built from the sanitized ID and a UUID. `PutFile` archives an individual GeoJSON feature. `PublishKafka_2_6` sends the same feature to Kafka. Both branches run independently. A file alone does not confirm delivery to Kafka.
- The Windows launcher writes new files under `%LOCALAPPDATA%\QuakeSpark\archive\<topic>\<level>`. Existing Kafka history is not backfilled into this archive. The portable template defaults to `./quake-archive/` with a severity subdirectory.

| Magnitude | Route | Archive and Spark level |
| --- | --- | --- |
| Below 2.5 | low | LOW |
| From 2.5 up to but excluding 4.5 | monitor | MEDIUM |
| 4.5 and above | alert | HIGH |

### Kafka and Spark

[earthquake.py](../spark/earthquake.py) creates missing topics through the Kafka Admin API, parses the original USGS GeoJSON schema, validates events, computes statistics and starts the local [monitor](../spark/monitor.py). A running broker is required. The Windows launcher starts one KRaft broker and controller on loopback ports 9092 and 9093. New topics use one partition and one replica. Existing topics keep their settings.

| Topic | Producer | Purpose |
| --- | --- | --- |
| `quake-events` | NiFi | Observed USGS events |
| `quake-manual` | Dashboard backend | Simulations submitted by hand |
| `quake-demo-<suffix>` | NiFi | One saved-hour replay per invocation |
| `quake-test-<suffix>` | Integration test | Isolated verification of rejected records and checkpoint reuse |

The live job uses five-second triggers and requests up to 500 offsets per trigger by default. The `events` query records accepted and rejected rows. The `source_windows` and `manual_windows` queries each use their own ten-minute event-time watermark. A current simulation cannot advance the watermark of delayed USGS data. Each five-minute UTC window groups by topic and level, counts messages and computes average depth in kilometres to three decimals. A window can change until Spark retires its state.

Spark checks for a nonblank ID, event type `earthquake`, epoch milliseconds from 1970 through five minutes ahead of the processing clock, magnitude from −5 to 12, longitude from −180 to 180, latitude from −90 to 90 and depth from −20 to 1,000 km. The form also requires a place of 1–100 characters and finite numeric inputs. GeoJSON coordinates are ordered longitude, latitude, depth. Invalid form entries never reach Kafka. The quality panel counts rejected Kafka records only, excluding records already filtered by NiFi.

### Persistence and recovery

| Location | Contents |
| --- | --- |
| `results\quakes.sqlite` | Events keyed by topic and ID, rejects by topic, partition and offset, windows by topic, start and level |
| `results\Live.csv` and `results\Manual.csv` | Most recent aggregate values for each source. Created after the first populated batch. |
| `results\Demo.csv` | Aggregate output of the last successful saved-hour demo |
| `%LOCALAPPDATA%\QuakeSpark\checkpoints\monitor` | Separate streaming offsets and state per query |
| `%LOCALAPPDATA%\QuakeSpark\broker-data` and `cache-data` | Kafka storage and persistent NiFi duplicate cache |
| `%LOCALAPPDATA%\QuakeSpark\demos` | Per-demo database, CSV and checkpoints |

Fresh queries start at the earliest retained offsets. Restarts use their checkpoints. Replaying the same batch updates window keys and ignores previously stored event and rejection keys. This does not guarantee end-to-end exactly-once delivery. A repeated ID at a new Kafka offset can increment a window count while the unique event count stays fixed. Very late records may appear on the map after their window has closed. Treat CSV and SQLite as local classroom outputs. The driver collects batches locally, and full CSV exports grow with history.

Keep the checkpoint directories and matching database together. Use a fresh output and checkpoint location for different input topics or incompatible query changes. Each demo or integration run creates a new topic and local files. They remain available for review and consume disk space.

## Prepare another Windows machine

Use a dedicated local installation with a trusted Windows user account. The launcher is designed for the default Anaconda installation under `%USERPROFILE%\anaconda3`. If Anaconda is installed elsewhere, adjust the environment path in the three launchers and [Prepare.ps1](../windows/Prepare.ps1).

1. Clone the branch and change to the repository root. From an Anaconda PowerShell prompt, prepare the environment.

```powershell
git clone --branch amr-yasser https://github.com/amiraazzam25/spark-big-data-project.git
Set-Location spark-big-data-project
conda create -n spark-big-data -c conda-forge python=3.10 openjdk=17 pip
conda activate spark-big-data
python -m pip install "setuptools<70" wheel
python -m pip install --no-build-isolation -r requirements.txt
```

2. Verify the publishers' checksums and extract the following distributions beneath `%LOCALAPPDATA%\QuakeSpark`. Use fresh folders. Do not point the launcher at an existing shared NiFi installation or production broker.

| Directory beneath QuakeSpark | Distribution |
| --- | --- |
| `jdk-11…\bin\java.exe` | One [Temurin 11](https://adoptium.net/temurin/releases/?version=11) runtime with `keytool.exe`. Use a directory starting with `jdk-11`. |
| `kafka_2.13-3.9.1\libs` | [Kafka 3.9.1 binary distribution](https://archive.apache.org/dist/kafka/3.9.1/kafka_2.13-3.9.1.tgz) |
| `nifi-1.28.1\conf` | [NiFi 1.28.1 full binary distribution](https://archive.apache.org/dist/nifi/1.28.1/), including the standard, Kafka 2.6, distributed cache, SSL and UpdateAttribute NARs |

3. With services stopped, run the following from the repository root.

```powershell
.\windows\Prepare.ps1
.\Live.cmd
```

The preparation script creates the application directories, downloads missing connector JARs from Maven Central, verifies four SHA-256 hashes and compiles the Java helpers with the environment's JDK 17 compiler targeting Java 11. The running services use Java 11. [WindowsFS.java](../windows/WindowsFS.java) uses inherited Windows file permissions for local checkpoints. [LocalBroker.java](../windows/LocalBroker.java) requests a JVM shutdown when the stop file appears. No WSL installation or third-party `winutils.exe` is required.

On first use, [services.py](../windows/services.py) backs up `nifi.properties` and configures a loopback HTTP interface without interactive authentication. It initializes Kafka storage only when its metadata is absent. [pipeline.py](../windows/pipeline.py) imports the enhanced template into an empty NiFi root, then [cache_tls.py](../windows/cache_tls.py) prepares a local PKCS12 certificate for the cache server and client. Protect the runtime directory, keep the services local and avoid forwarding their ports. The course versions are intended for an isolated lab.

## Use an existing broker and Spark installation

Install the Python dependencies and use Spark 3.2.4 with Scala 2.12 and Java 11. From the repository root on a local Unix-like host, run the following with a reachable Kafka broker.

```bash
spark-submit --master "local[2]" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4 \
  spark/earthquake.py --bootstrap 127.0.0.1:9092 --home results/monitor
```

For live ingestion, import **Quake_Router_Enhanced.xml** into a dedicated process group on NiFi 1.28.1. Create a DistributedMapCacheServer on port 4557 with a writable persistence directory. Configure the server and the template's DistributedMapCacheClientService with a matching SSL context and trust settings. Enable the SSL service, server and client in that order. Set the Kafka bootstrap address and topic, set writable input and archive directories, start downstream processors and then start `InvokeHTTP`. Keep `GetFile` stopped during live polling. The template contains no private certificates or machine-specific passwords.

The Spark job expects one original USGS feature per Kafka message, including `properties` and `geometry.coordinates`. If using another NiFi flow, check the Kafka payload before switching topics. A flattened archive record with top-level `mag` and `depth` lacks the coordinates needed for this map.

| Argument | Default and use |
| --- | --- |
| `--bootstrap` | `127.0.0.1:9092`. The broker must allow listing and creating topics. |
| `--topic` | `quake-events`. Keep the source distinct from `quake-manual`. |
| `--home` | `results/monitor`. The Windows live launcher supplies `results`. |
| `--checkpoint` | Defaults to `checkpoints` under the output folder. |
| `--limit` | 500 offsets per live trigger. Use a positive integer. |
| `--port` | 8765 for the loopback dashboard. |
| `--once` | Read the available source snapshot and exit without starting the form or server. Use a separate output directory from a live run. |

## Verification

Run from the repository root in the prepared environment. The first command uses local Spark with the saved datasets. The second requires Kafka and creates a new test topic. The third exercises the Windows services and NiFi archive.

```powershell
conda activate spark-big-data
python -m unittest discover -s tests -v
python tests/replay_kafka.py
.\Demo.cmd --quiet
```

The following checks passed on Windows on 17 December 2026 with Python 3.10, PySpark 3.2.4, Kafka 3.9.1, NiFi 1.28.1 and a Java 11 runtime.

| Check | Observed result |
| --- | --- |
| [Regression suite](../tests/test_router.py) | Five tests passed. Covered ID generation, coordinate order, invalid inputs, boundary classification, timestamp validation, sample counts, depth averages and repeated writes. |
| Hour sample via NiFi → Kafka → Spark | Seven JSON files and seven counted events. Six LOW, one MEDIUM and zero HIGH. Live polling resumed after the demo. |
| UTC window spot checks on 7 December | At 16:45, LOW averaged 3.0 km and MEDIUM 10.0 km. At 17:15, LOW averaged 13.08 km. |
| Day sample via Spark | Of 277 features, 197 LOW, 55 MEDIUM and 24 HIGH were accepted. One explosion was rejected. |
| [Kafka restart test](../tests/replay_kafka.py) | Added one malformed message to the day sample. Two successive runs against the same checkpoints each showed 276 accepted events, 276 in the aggregate counts and two rejects. |
| Dashboard and form | 0.8 classified LOW, 2.5 MEDIUM and 4.5 HIGH. A magnitude of 99 returned HTTP 400. A second 4.5 submitted in Chrome produced a simulated alert and two HIGH results under the filter. |
| Service restart | Four simulations persisted across restart. A live snapshot showed 43 unique USGS events. That figure depends on feed activity and retained history. |

The Windows restart, existing local installation and replay paths were exercised. A clean installation on a second computer and the Unix command were not independently tested.

## Troubleshooting

- **No new live points.** Check the timestamp of the latest event and the NiFi `InvokeHTTP` bulletin. The same USGS IDs can appear on several consecutive polls. A running Spark query alone does not prove the upstream feed is reachable.
- **Startup fails.** Check the runtime paths, the UpdateAttribute NAR and ports 18080, 4557, 9092, 9093 and 8765. Avoid running another broker or a second launcher concurrently. Spark may choose a different UI port if 4040 is occupied. Read the actual URL in the live log.
- **A CSV stops updating.** Close it in Excel. Look for `Live-latest.csv` or `Manual-latest.csv` and wait for the next updated window.
- **An event is missing.** Inspect the quality panel, the NiFi queues and the corresponding Kafka topic. The saved sample goes to `Demo.csv`. It never enters the live view.
- **Runtime logs.** Open a second PowerShell window and follow the relevant file. Press Ctrl+C to end the log view.

```powershell
$runtime = Join-Path $env:LOCALAPPDATA 'QuakeSpark'
Get-Content "$runtime\live.log" -Tail 30 -Wait
Get-Content "$runtime\nifi-1.28.1\logs\nifi-app.log" -Tail 30
Get-Content "$runtime\kafka.log" -Tail 30
Get-Content "$runtime\demo-spark.log" -Tail 30
```

The [saved data](../data/README.md) and live feed come from the [USGS Earthquake Hazards Program](https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson.php). The local [SVG map](../spark/land.svg) uses public-domain [Natural Earth 1:110m land polygons](https://www.naturalearthdata.com/downloads/110m-physical-vectors/110m-land/) converted from [GeoJSON](https://github.com/nvkelso/natural-earth-vector/blob/master/geojson/ne_110m_land.geojson). No map API key is required.
