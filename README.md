# Kloud Kart live shopper activity

A Spark Structured Streaming pipeline that turns Kloud Kart's shopper-event
feed (CSV micro-batches dropped into a folder) into PostgreSQL tables that
can be queried within 30 seconds, with a per-category scoreboard, safe
handling of duplicates and late data, and a freshness alert.

## Prerequisites

- Docker Desktop with Docker Compose v2 (verified with Docker 29.9.2,
  Compose 5.6.1).
- Python 3.10 or later on the host, to run the event generator. The
  generator uses only the standard library.
- The cohort name given by the instructor (it seeds the feed).

All runtime components are pinned:

| Component | Version | Where it is pinned |
|---|---|---|
| PostgreSQL | 16.16 | `docker-compose.yml` |
| Spark (Scala 2.13, Java 17, Python 3.10.12) | 4.1.3 | `spark/Dockerfile` |
| PostgreSQL JDBC driver | 42.7.13 | `spark/Dockerfile` |
| psycopg | 3.3.6 | `spark/Dockerfile` |

## Setup

1. Create `.env` from the template and set the same strong password for
   `POSTGRES_PASSWORD` and `PGPASSWORD`. `.env` is git-ignored and is the
   only place a password exists.

   ```bash
   cp .env.example .env
   ```

   ```powershell
   Copy-Item .env.example .env
   ```

2. Start PostgreSQL and the Spark runtime (the same command in bash and
   PowerShell):

   ```
   docker compose up -d --build
   docker compose ps
   ```

   Expected: `db` reports `healthy` and `spark` reports `Up`.

   If a host port is already taken by another process, change it in `.env`
   (`POSTGRES_PORT`, `SPARK_UI_PORT`, `MAILPIT_UI_PORT`, `MAILPIT_SMTP_PORT`)
   and run the command again. The container-side ports never change.

Git Bash on Windows rewrites arguments that look like Unix paths
(`/opt/...`) before Docker sees them. Prefix container commands with
`MSYS_NO_PATHCONV=1` in Git Bash; PowerShell and Linux or macOS shells
need nothing extra.

## Run the feed

The generator runs on the host and writes CSV micro-batches into `landing/`.
The cohort name seeds the feed, so the same cohort always produces the same
events and defects. This project uses cohort `cohort_1`.

```
python event_generator.py --cohort cohort_1 --out ./landing
```

The default run writes one file about every 3 seconds for 20 minutes. Other
options (`--minutes`, `--flash-sale`, `--rate`, `--replay`) are described in
the generator's header.

## Profile the feed

The profiling job reads everything in `landing/`, applies the same contract
as the pipeline, and prints a markdown report. It never writes or deletes.

```bash
MSYS_NO_PATHCONV=1 docker compose exec -T spark spark-submit /opt/kloudkart/jobs/profile_feed.py
```

```powershell
docker compose exec -T spark spark-submit /opt/kloudkart/jobs/profile_feed.py
```

## Repository layout

| Path | Contents |
|---|---|
| `docker-compose.yml`, `spark/Dockerfile` | Runtime: PostgreSQL and the Spark container (provided; PostgreSQL tag pinned) |
| `.env.example` | Configuration template, no secrets |
| `event_generator.py` | Feed simulator (provided, run as shipped) |
| `jobs/feed_contract.py` | The feed's data contract: parsing, normalisation, quarantine rules and quality flags, shared by every job |
| `jobs/runtime.py` | Configuration from the environment and the Spark session (local mode sized to the CPU quota, UTC) |
| `jobs/profile_feed.py` | Batch profiling report over the landing folder |
| `runs/run_log.md` | Index of every deliberate run; each number in a document traces back to a row |
| `runs/<run id>/query_results/` | Saved outputs that documents cite (raw `.log` files stay local and are git-ignored) |
| `docs/data_findings.md` | Every feed problem, how it was detected, its effect on Nana's numbers, and how it is handled |

## Conventions

| Dimension | Convention |
|---|---|
| Document structure | The course house templates: ADR, data findings, client memo, improvement beyond the brief, and measurement report |
| File names | snake_case (`data_findings.md`, `latency_report.md`, `client_memo.md`, `improvement.md`), except ADRs |
| ADR files | `decisions/ADR-00N-short-slug.md`, as the house template requires |
| Headings | Sentence case, using the template's headings exactly where a template applies |
| Document voice | First person ("I chose…"), as the templates are written |
| ADR alternatives | Alternative A / Alternative B / Alternative C |
| Finding ids and severity | `F-01`, `F-02`…; severity Critical, High, Medium or Low, defined in `docs/data_findings.md` |
| Timestamps | UTC, ISO 8601 (`2026-12-15T09:09:24Z`) |
| Run IDs | `run_<UTC start YYYYMMDDTHHMMZ>_<purpose>` |
| Commits | Conventional Commits, one logical change each, with a body when not trivial |

## Changes to the provided files

| File | Change | Reason |
|---|---|---|
| `docker-compose.yml` | `postgres:16` pinned to `postgres:16.16` | A floating tag can change between runs; 16.16 is the same image digest `postgres:16` resolved to on 2026-12-15 |
| `docker-compose.yml` | Repaired a comment where two lines had been joined | Readability only |
| `docker-compose.yml` | `SPARK_CPUS` passed into the Spark container | The CPU quota does not hide the host's 8 cores from the JVM; jobs run `local[SPARK_CPUS]` so Spark does not oversubscribe its 2-CPU quota |
