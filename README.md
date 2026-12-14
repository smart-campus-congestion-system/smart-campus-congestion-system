# Smart Campus Congestion System

Follow student entry and exit events from Kafka to a Scala dashboard. The Windows walkthrough runs a bounded replay with real Kafka, Spark, MongoDB and a trained classifier. Its inputs are synthetic. No live university records are required.

## Architecture and team

```mermaid
flowchart LR
  A[Python generator] --> B[Kafka producer] --> K[Kafka]
  K --> S[Spark Structured Streaming] --> M[(MongoDB windows)]
  K --> F[Bloom audit]
  H[Separate training events] --> T[Spark ML decision tree]
  T --> P[15 minute classification]
  M --> P
  F --> D[(MongoDB results)]
  P --> D
  M --> U[Scala dashboard]
  D --> U
```

| Contributor | Directory | Responsibility |
| --- | --- | --- |
| Ayman | [data-processing](data-processing/) | Python event generation, CSV datasets and acknowledged Kafka delivery |
| Nouraldeen | [spark-streaming/SparkStreaming](spark-streaming/SparkStreaming/) | Scala 2.12, Spark SQL 3.5.5, watermarking, aggregation and MongoDB writes |
| Menatallah | [bloom-prediction](bloom-prediction/) | Bloom filter, exact comparison, daily occupancy, Spark ML decision tree and tests |
| Amir | [integration-dashboard](integration-dashboard/) | Scala 2.13, MongoDB storage, alerts, CSS, facility history, tests and separate demo |

[Run.ps1](tests/Run.ps1) orchestrates separate JVMs. [tools/kafka](tools/kafka/) resolves Kafka 3.9.0 independently. See [integration notes](docs/Integration.md) and [Amir's original branch guide](docs/Amir-Integration.md) for provenance. Use the commands below for the current layout.

## Full system execution on Windows

Use a short local path, JDK 21, sbt 1.10.7, Python 3.12, MongoDB Community Server and Windows Hadoop binaries compatible with Spark 3.5.5. Set HADOOP_HOME to the directory containing bin/winutils.exe and bin/hadoop.dll. Keep several GB free for dependencies and database journals.

### MongoDB setup

Start the local MongoDB service on 127.0.0.1 port 27017. If installed as a stopped Windows service, run `Start-Service MongoDB` in an elevated terminal. The script assumes a loopback-only server without authentication. Do not expose it externally.

### Build, test and run

From the repository root in PowerShell, adjust the Hadoop path if necessary.

```powershell
$env:HADOOP_HOME = "C:\hadoop"
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install kafka-python==3.0.13
powershell -NoProfile -File tests\Run.ps1 -BuildOnly
powershell -NoProfile -File tests\Run.ps1 -Python .\.venv\Scripts\python.exe
```

Build once after checkout and repeat after moving the repository or changing code. The first command using sbt downloads dependencies. Build logs and generated classpaths stay under .runtime. Wait for PASS, then open [Kafka replay](http://127.0.0.1:8501/?source=replay). Select Student Services, apply the filter, expand History and inspect Latest Bloom evaluation. Pause disables automatic refresh. Refresh manually to reload MongoDB. Press Enter in the terminal to stop the dashboard and broker. MongoDB stays running.

### Kafka setup and Spark execution

The launcher starts a local single-node KRaft broker and controller on ports 19092 and 19093. It uses a fresh topic, checkpoint and database each run. No external broker or Docker setup is needed. The producer waits for every delivery acknowledgement. SmartCampusStreaming reads from earliest with AvailableNow, processes the finite topic and exits. Its default standalone mode remains continuous with latest offsets.

### Bloom filter and prediction

The generator writes two independent one-day scenarios using different seeds and the same facility metadata. The denser training scenario provides congestion examples. Original CSV files remain unchanged. Training deduplicates IDs, constructs daily 15-minute observations and learns the next adjacent interval's congestion class. The split is chronological per facility. The model and feature assembler go under the run directory.

PublishForecasts audits raw Kafka IDs with the original Bloom filter and compares exact distinct IDs with MongoDB totals. It groups five-minute Spark windows into local quarter hours for scoring. The dashboard displays HIGH for a predicted ratio of at least 80% and BELOW 80% otherwise. Current occupancy uses 40% and 75% thresholds. Forecasts refer to each facility's latest recorded interval. A final partial interval can reduce accuracy. This is an educational replay, with scoring after the stream drains. New live events require another scoring run.

### Dashboard execution and tests

The script starts amir.Dashboard on 127.0.0.1 port 8501. The separate [CSV demo](integration-dashboard/README.md) uses illustrative counts in a different database. For an unattended run add `-CheckOnly` to the last invocation. It stops after HTTP checks. To inspect individual modules, run `sbt compile test` from each Scala project directory.

The replay check compares CSV-derived counts, timestamps, capacity, occupancy and congestion with stored windows. HTTP checks cover health, inline CSS, eight forecast cards, Bloom results, a filtered chart and pause. The runner keeps each run's data locally for inspection.

## Troubleshooting

- A port conflict means another service is using 8501, 19092 or 19093. Stop your previous run before retrying.
- For MongoDB errors verify connectivity, available disk space and permission to create indexes. The health URL alone checks HTTP only.
- For Hadoop errors verify HADOOP_HOME and the two Windows binaries. For class loading errors rebuild from the current directory.
- A single training class cannot support this classifier. Use the generated training scenario and inspect the printed label counts. Never insert fabricated forecasts.
- For broker or dashboard startup errors inspect kafka.err and ui.err in the latest .runtime run folder.
