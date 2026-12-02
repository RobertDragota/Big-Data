# WikiPulse

WikiPulse is a Python-first, locally runnable Wikipedia recent-change pipeline. It fetches a site-filtered rowiki backfill from MediaWiki's RecentChanges API, listens to rowiki's live EventStreams edits, replays archives through Kafka, stores Delta bronze/silver/gold tables in Garage, computes page baselines with Spark, detects edit bursts, and serves a rolling top-edited-pages list and alerts from Redis. PostgreSQL stores thresholds and batch summaries; Prometheus/Grafana show pipeline health and historical activity; Superset is included for SQL-based historical exploration.

The initial delivery implements the PDF's core goals and the complete local service stack. A site-specific API is used for bounded history because the EventStreams recent-change stream is global and must be filtered client-side; using it for a rowiki-only backfill would download unrelated wikis' traffic. EventStreams remains the continuous live input. Large XML dump/pageview ingestion, the removal-speed/edit-war/pageview-spike rules, and broader reports remain follow-up work. The seven-day recent-change archive is not a substitute for years of MediaWiki history.

## Prerequisites

The latest workspace check found Windows 11 Pro, WSL 3.0.5 (default version 2), Docker Desktop with Docker Engine 29.10.1 (Linux containers, ~7.6 GiB VM memory), Docker Compose v5.8.1, Python 3.12.10, and Git. `docker run hello-world` succeeds, `docker compose config` validates, and every pinned third-party image tag resolves. Docker Desktop is set to manual start, so launch it before running `docker compose`. All configured host ports are free; another process is using port 8000, so the metrics exporter is mapped to host port 8001 instead. The project requires Docker Desktop with the WSL 2 backend, Docker Compose v2, and enough memory for Kafka/Spark (8 GB system memory is a practical minimum; run only one Spark profile at a time).

On Windows, install Docker Desktop from [the official installer](https://docs.docker.com/desktop/setup/install/windows-install/) or use:

```powershell
winget install --exact --id Docker.DockerDesktop
```

If prompted, enable/install WSL 2 (`wsl --install` in an elevated PowerShell), restart Windows, launch Docker Desktop, and wait until its engine is running. Then verify:

```powershell
docker version
docker compose version
```

If PowerShell blocks the local setup script, run it in a process-scoped policy override:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\setup.ps1
```

The setup script checks Docker Engine and Compose, then creates ignored local secrets in `.env`, a Garage configuration, and the data/checkpoint directories. It is safe to rerun: generated credentials are preserved. These development credentials are not intended for a public or production deployment.

## Start the services

### One-command startup and collection (Windows)

Run this from any folder:

```powershell
powershell -ExecutionPolicy Bypass -File D:\big_data\scripts\start.ps1
```

The launcher starts Docker Desktop if needed, generates missing local configuration,
builds the application images, starts the core services, collects seven days of
Romanian Wikipedia edit/new events, runs Spark batch processing, starts Spark
streaming with a fresh burst-detection checkpoint, and replays the archive through
Kafka without replay delays. Only after the replay does it start the restartable
`live-collector`, because live events would otherwise advance the 30-minute
event-time watermark and the older replayed events would be dropped as late.
It then starts Grafana and Superset.
It waits for the web endpoints and opens them in your default browser. Kafka,
Redis, PostgreSQL and Spark are backend services, not web dashboards; Garage's
port 3903 is an Admin API, not a GUI. Its health endpoint and the metrics endpoints
are opened alongside the actual dashboards.

Set `WIKIPULSE_USER_AGENT` in `.env` to a descriptive project contact before
collecting. Credentials are in `.env`; the launcher never displays them.
Superset's database connection still needs the configuration described below.
The first launch downloads large images and Spark connector jars.

- Use `-Days 1` for a smaller initial backfill.
- Use `-SkipHistory` on subsequent launches to resume live collection without
  recollecting, rerunning batch or replaying history. This requires a previously
  successful batch run to have created the page baselines.
- Use `-NoBrowser` to leave browser tabs closed.
- A normal launch temporarily stops existing live workers before batch processing
  so the two Spark jobs do not compete for memory or read an archive still being
  written. Use `-SkipHistory` for routine restarts; duplicates in repeated backfills
  are deduplicated downstream. It does not collect all Wikipedia languages or
  years of history, nor the deferred pageview/dump sources.
- Any failed step stops the script with an error; already started services and
  collected data are kept for diagnosis. Inspect `docker compose logs --tail 100`.

Monitor collection with `docker compose logs -f live-collector spark-stream`.
Stop the application without deleting data:

```powershell
Set-Location D:\big_data
docker compose --profile live --profile stream --profile dashboards down
```

### Collecting continuously for a week or more

After one launch, `live-collector` and `spark-stream` keep running in Docker
(restart policy `unless-stopped`), so no terminal needs to stay open. The PC must
stay awake with Docker Desktop running. After sleep, a reboot or a network drop,
the collector resumes from `data\state\last_event_id.txt`. EventStreams keeps
about 7 days, so shorter gaps are filled automatically. After a reboot, run
`.\scripts\start.ps1 -SkipHistory`. Prometheus keeps 30 days of metrics.

Refresh the historical tables and baselines (for example once a day). Live
workers pause during the batch and then resume from their saved position:

```powershell
Set-Location D:\big_data
docker compose --profile live --profile stream stop live-collector spark-stream
docker compose --profile batch run --rm spark-batch
docker compose --profile live --profile stream start spark-stream live-collector
```

### Manual startup

From `D:\big_data` (Compose looks for `compose.yaml` in the current folder; running it elsewhere fails with `no configuration file provided: not found`):

```powershell
Set-Location D:\big_data
.\scripts\setup.ps1
docker compose config -q
docker compose up -d
docker compose ps
```

The default profile starts the single-node Kafka KRaft broker, Garage S3 storage, Redis, PostgreSQL, Kafka/Redis metrics exporters, and Prometheus. First startup downloads the pinned service images and creates the Kafka topic.

To start the dashboards and reporting UI:

```powershell
docker compose --profile dashboards up -d
```

- Grafana: <http://localhost:3000> (username `admin`; password in `.env`)
- Superset: <http://localhost:8088> (username/password in `.env`)
- Prometheus: <http://localhost:9090>
- Garage S3 API: <http://localhost:3900>
- Garage Admin API: <http://localhost:3903/health> (admin token in `.env`; not a dashboard)

The WikiPulse Grafana dashboards are provisioned automatically (the Redis datasource plugin is installed on Grafana start). The live/health board shows the top 10 most edited pages and live counters straight from Redis, recent edit-burst alerts, events per second, processing delay and Kafka consumer lag; the historical board queries Spark summaries in PostgreSQL. Superset uses the same local PostgreSQL instance; add a database in **Settings → Data → Databases** with SQLAlchemy URI:

```text
postgresql+psycopg2://wikipulse:<POSTGRES_PASSWORD>@postgres:5432/wikipulse
```

Replace `<POSTGRES_PASSWORD>` with the generated value in `.env`. The same database contains `page_summary`, `page_hourly`, `alerts`, and `rule_thresholds`.

## Run the core data flow

1. Collect and archive the latest week of rowiki events from the site-specific RecentChanges API. Wikimedia history is finite and may be unavailable; the command fails visibly if the requested range cannot be fetched.

   ```powershell
   docker compose --profile tools run --rm collector collect --days 7
   ```

   This writes hourly gzip JSONL files under `.\data\archive`. Set `WIKIPULSE_USER_AGENT` in `.env` to a descriptive value containing a project contact before collecting from Wikimedia. To backfill through EventStreams instead, pass `--source eventstreams`; that option filters the global stream locally and is less efficient.

2. Run the Spark batch job. It writes raw, typed/deduplicated, hourly, and per-page baseline Delta tables to Garage and refreshes the PostgreSQL summary tables. A page's usual hourly count is its edits divided by all hours in the archived period, so quiet hours count as zero.

   ```powershell
   docker compose --profile batch run --rm spark-batch
   ```

3. Start the Structured Streaming consumer before replaying events and wait for `WikiPulse streaming queries are running` in its log. It reads the stored baselines and requires the Kafka topic created by the default stack. The burst query starts from the latest Kafka offset, so delete `data\checkpoints\bursts` (while `spark-stream` is stopped) before replaying an older week again.

   ```powershell
   docker compose --profile stream up -d spark-stream
   ```

4. Replay the archived week into Kafka at 60× speed (the inter-event delay is capped at two seconds). The live stream updates Redis and emits burst alerts to Redis/PostgreSQL.

   ```powershell
   docker compose --profile tools run --rm replay --rate-multiplier 60 --max-delay-seconds 2
   ```

5. Inspect service status/logs and the dashboards:

   ```powershell
   docker compose ps
   docker compose logs --tail 100 spark-stream
   ```

For continuous live collection instead of replay, run `docker compose --profile tools run --rm collector listen`. It archives only rowiki events, publishes them to Kafka, and resumes from the saved EventStreams event ID after disconnects. Start it after any replay has been processed.

The archive is the recovery/replay source. Re-running collection may append duplicates; silver processing and the live consumer deduplicate by event ID. The core burst rule can be tuned in PostgreSQL (`rule_thresholds` row `edit_burst`) without rebuilding the image. Delta tables and Kafka checkpoints live on the Garage and local `data\checkpoints` volumes respectively. The streaming job commits processed offsets to the `wikipulse-stream` consumer group so Kafka lag is visible in Prometheus.

## How the system maps to the architecture review

There is one collector with two modes, feeding one Kafka topic and two processing paths:

| Architecture element | Implementation |
| --- | --- |
| Collector, demo mode (fetch last 7 days) | `wikipulse collect` (rowiki RecentChanges API by default, the review's fallback; `--source eventstreams` uses EventStreams history) → hourly gzip archive in `data\archive` |
| Collector, continuous mode | `wikipulse listen` / `live-collector`: EventStreams SSE → archive + Kafka, resumes from the last event id |
| Replay tool | `wikipulse replay` → Kafka at a chosen speed |
| Kafka | Topic `wikipulse.recentchange`, 3 partitions, KRaft |
| Batch path (bronze/silver/gold) | `spark-batch`: Delta tables `bronze_recentchange`, `silver_recentchange` (MERGE on event id), `quarantine_recentchange`, `gold_hourly_counts`, `gold_page_baselines` in Garage S3 + PostgreSQL `page_hourly`/`page_summary` |
| Speed path | `spark-stream`: Redis live counters and top pages; 10-minute sliding windows joined with gold baselines; edit-burst alerts to Redis and PostgreSQL |
| Rule thresholds | PostgreSQL `rule_thresholds` |
| Monitoring | Prometheus (events/s, delay, Kafka lag) and the Grafana live & health board |
| Historical reports | Grafana historical board and Superset on PostgreSQL |

Not implemented (outside the agreed core scope): the large-removal, edit-war and reading+editing-spike rules, pageview and dump ingestion, multi-year history, and a second wiki.

## Inspect a running system

```powershell
cd D:\big_data
docker compose --profile live --profile stream --profile dashboards ps
docker compose logs -f live-collector spark-stream
Get-ChildItem -Recurse data\archive | Select-Object -Last 5

# Kafka: topic, partitions, sample messages and consumer lag
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic wikipulse.recentchange
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic wikipulse.recentchange --from-beginning --max-messages 3
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group wikipulse-stream

# Redis: speed layer
docker compose exec redis redis-cli ZREVRANGE wikipulse:edits:recent 0 9 WITHSCORES
docker compose exec redis redis-cli GET wikipulse:metrics:events_processed
docker compose exec redis redis-cli LRANGE wikipulse:alerts:recent 0 4

# PostgreSQL: thresholds, baselines and alerts
docker compose exec postgres psql -U wikipulse -d wikipulse -c "SELECT * FROM rule_thresholds;"
docker compose exec postgres psql -U wikipulse -d wikipulse -c "SELECT title, usual_hourly_edits, hours_observed FROM page_summary ORDER BY usual_hourly_edits DESC LIMIT 10;"
docker compose exec postgres psql -U wikipulse -d wikipulse -c "SELECT title, window_start, edit_count, threshold FROM alerts ORDER BY edit_count DESC LIMIT 10;"

# Delta lake files in Garage
docker compose exec garage /garage bucket info wikipulse
```

## Local Python tests

Python 3.11 or 3.12 is supported. Install the project and run its offline tests:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[test]"
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

The Spark jobs run in the Docker image, which installs the pinned PySpark and Delta Lake dependencies. S3A and Kafka connector jars are resolved by Spark from Maven Central on first job start, so the Docker host needs outbound internet access.
The application image uses Python 3.11 on Debian Bookworm for Java 17 availability.
The Superset image extends the official image with its PostgreSQL driver.
Superset's internal metadata uses the separate `superset_metadata` PostgreSQL
schema so its own tables do not collide with WikiPulse's analytics tables.
RecentChanges backfills pace pagination and honor HTTP 429 `Retry-After` responses
by retrying the same page, with a bounded retry count and visible progress messages.

## Components and exposed ports

| Component | Purpose | Local port |
|---|---|---:|
| Kafka (KRaft) | Replayable event topic | 29092 |
| Garage | S3-compatible Delta lake / Admin API | 3900, 3903 |
| PostgreSQL | Rule thresholds and batch summaries | 5432 |
| Redis | Live counters, top pages, alerts | 6379 |
| Prometheus | Pipeline metrics | 9090 |
| Kafka exporter | Consumer lag metrics | 9308 |
| WikiPulse metrics exporter | Redis-backed stream counters/delay | 8001 |
| Grafana | Live, health, and historical boards | 3000 |
| Superset | Historical SQL exploration | 8088 |

`docker compose down` stops containers but preserves named volumes and local archives. **Do not use `docker compose down -v` unless you intend to delete Kafka, Garage, Redis, PostgreSQL, and dashboard state.** This single-node educational setup is not production HA and exposes unauthenticated local Kafka, Redis, and PostgreSQL ports on the host.

## Troubleshooting

- **Docker command not found / engine unavailable:** install or start Docker Desktop, enable its WSL 2 backend, then rerun the setup script.
- **Port is already allocated:** stop the process using that port or change the corresponding host-side mapping in `compose.yaml`; keep the service/container port unchanged.
- **Garage/Spark S3 errors:** rerun `.\scripts\setup.ps1` only if the generated files are missing, then check `docker compose logs garage`. Do not rotate `.env` secrets against an existing Garage volume.
- **No archived events:** EventStreams historical retention is finite. Try a shorter `--days` value and ensure the collector can reach Wikimedia; do not treat a failed or partial fetch as a complete week.
- **No burst alerts:** replay after `spark-stream` reports its queries are running, with a fresh `data\checkpoints\bursts` and before live collection starts, and after a successful batch job produced `gold_page_baselines`; tune the `edit_burst` parameters if the sampled week is quiet.
- **Docker unavailable on this machine:** install Docker Desktop using the commands above before attempting `docker compose` operations. The Python unit tests can still run without Docker.

## References

- [EventStreams HTTP Service](https://wikitech-static.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service)
- [Garage Quick Start](https://garagehq.deuxfleurs.fr/documentation/quick-start/)
- [Docker Desktop for Windows](https://docs.docker.com/desktop/setup/install/windows-install/)
