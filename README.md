# Earthquake Alert Router

Big Data course project · Idea 10

## Amr Yasser's streaming dashboard

Start with the [installation and demonstration guide](docs/AMR_YASSER.md). On a prepared Windows machine, open **Live.cmd** and wait for the [local dashboard](http://127.0.0.1:8765/). Choose **Simulate event** to test a magnitude and location. **Demo.cmd** runs the saved seven-event sample through NiFi, Kafka and Spark. **Stop.cmd** shuts down the local services.

This branch adds [a NiFi template](nifi/Quake_Router_Enhanced.xml) with rate control and a JSON archive, [a Spark entry point](spark/earthquake.py) that creates Kafka topics, an interactive map, separate simulation results, local alerts and checkpoint recovery. See the [test results](docs/AMR_YASSER.md#verification) for expected counts and replay checks.

The pipeline polls the USGS earthquake feed once a minute. Apache NiFi splits the response into individual events, filters out non-earthquake records, deduplicates events by ID, and routes them by magnitude. Kafka carries one JSON event per message on `quake-events`. PySpark Structured Streaming prints the count and average depth in kilometres for each magnitude class and five-minute UTC window.

| Magnitude | NiFi route | Spark class |
| --- | --- | --- |
| Below 2.5 | low | LOW |
| 2.5 to below 4.5 | monitor | MEDIUM |
| 4.5 and above | alert | HIGH |

## Project team

- Amira Magdy (Team Leader)
- Ali Abdou
- Salma salah
- Amr Yasser
- Zeinab Mahmoud
- Mohamed Hindawy

## Original team workflow and submission

1. Follow the [setup and run guide](docs/RUNBOOK.md) to start Kafka, import the NiFi template and run Spark.
2. Use the [demo and test checklist](docs/DEMO.md) for the live, offline and direct Kafka demonstrations.
3. Open the [evidence index](evidence/README.md) for test inputs, expected counts and evidence status.

| Folder | Contents |
| --- | --- |
| `nifi/` | Original and enhanced NiFi 1.28.1 templates |
| `windows/` | Local setup, service controls and Java helpers |
| `tests/` | Spark regression tests and Kafka replay test |
| `spark/` | Structured Streaming application and saved-feed replay helper |
| `data/` | Two saved USGS GeoJSON responses |
| `docs/` | Setup, Kafka commands, and demonstration steps |
| `evidence/` | Test evidence index |
| `submission/` | Presentation and cover-sheet draft |

Open the [PowerPoint presentation](submission/Earthquake_Alert_Router_Presentation.pptx) and the [Selected Topics cover draft](submission/Selected_Topics_Cover_Draft.docx).

The data comes from the [USGS real-time GeoJSON feeds](https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson.php).
