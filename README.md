# Smart Campus Integration Dashboard

Amir Alaa Mohammad Abdo's dashboard tracks campus occupancy, congestion alerts and five-minute forecasts. All application logic, HTML rendering, data processing, MongoDB integration and tests are written in Scala 2.13.15. The server embeds the packaged campus.css stylesheet in each page.

## Run locally on Windows

Install JDK 21, sbt (the project selects 1.10.7) and MongoDB Community Server. Configure MongoDB as a Windows service bound to 127.0.0.1 on port 27017. If stopped, run `Start-Service MongoDB` in an elevated PowerShell session. Keep unauthenticated databases on loopback. No containers or external stream are needed for the demo.

From the directory containing build.sbt, run the following in PowerShell.

```powershell
$env:MONGODB_URI = "mongodb://127.0.0.1:27017"
$env:MONGODB_DATABASE = "smart_campus"
$env:MONGODB_COLLECTION = "streaming_metrics"
sbt compile
sbt test
sbt "Test / runMain amir.Checks --mongo"
sbt "runMain amir.Demo"
sbt "runMain amir.Dashboard"
```

Open the [populated demo](http://127.0.0.1:8501/?source=demo). Select a facility, click Apply and expand History to inspect its chart. Pause disables automatic refresh. Stop the server with Ctrl+C.

Offline tests use generated events and need no database. The live checks create and drop a randomly named test database. In another terminal, run `Invoke-RestMethod http://127.0.0.1:8501/health` for HTTP readiness. Expect `ok`. Open a page to check database access. Database errors return HTTP 503.

## Sources and storage

| Source | Default database | Input |
| --- | --- | --- |
| [Stream](http://127.0.0.1:8501/?source=stream) | smart_campus | External five-minute windows |
| [Replay](http://127.0.0.1:8501/?source=replay) | smart_campus_replay | Previously recorded stream |
| [Demo](http://127.0.0.1:8501/?source=demo) | smart_campus_demo | Scala-generated events or optional CSV |

The home page prefers stream data and falls back to replay. Choose Demo explicitly. Database suffixes follow MONGODB_DATABASE. Use a fresh base name for a different dataset. Never commit connection credentials.

Demo deduplicates event IDs and groups entries and exits by facility and five-minute window through 12:30 on the last day. Its illustrative forecast repeats the latest net flow with a floor of zero. To use your own data, set CAMPUS_DATA to a directory containing two UTF-8 CSV files with a header and simple unquoted columns in this order.

- `campus_locations.csv` uses location_id, location_name, capacity.
- `campus_events.csv` uses event_id, person_id, location_id, local ISO timestamp (e.g. 2026-05-04T09:15:00), ENTRY or EXIT.

Leave CAMPUS_DATA unset for the built-in example. CAMPUS_TIMEZONE defaults to Asia/Jerusalem, REFRESH_SECONDS to 15 and BIND_ADDRESS to 127.0.0.1.

Storage indexes windows by location_id and window_start. Page loads rebuild occupancy from cumulative net_flow and write derived records. Missing events or an incorrect starting count affect estimates. Negative balances are unknown. Occupancy levels change at 40% and 75% of capacity. High occupancy or a high forecast raises an alert.

| Collection | Contents |
| --- | --- |
| streaming_metrics | location_id, location_name, capacity, batch_id, window_start, window_end, processed_at (BSON dates for timestamps), entry_count, exit_count, total_events, net_flow, entry_pressure_ratio and congestion_indicator |
| occupancy | Source fields plus occupancy and occupancy_level |
| predictions | Source key and timestamp, predicted count, level, model, target and results |
| bloom_results | Run ID, processing time and results |

Stale forecasts are hidden. Live forecasts require an external writer. For an optional comparison with a completed external replay, set CAMPUS_DATA to the matching ordered CSV directory and run `sbt "Test / runMain amir.Checks --replay=1352"` with the actual number of input rows.

## Original repository description

The following text preserves the initial repository description for historical context.


> # smart-campus-integration-dashboard
> MongoDB, Streamlit, Docker and Integration.
