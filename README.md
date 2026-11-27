# GitHub Events Analytics with PySpark

A date-scoped batch pipeline for measuring public GitHub activity. It reads hourly GH Archive gzip files, normalizes event-specific fields, and writes daily Parquet partitions. Each stage runs through `spark-submit` in a Docker container. Processing uses local files and Spark SQL expressions throughout.

## Run one hour

Install Docker with Compose v2. Run these commands from the checkout in a Bash shell. The first build installs Java 17, Python 3.11 and PySpark 3.5.8.

```bash
docker compose build
curl -fL --retry 3 https://data.gharchive.org/2015-01-01-15.json.gz -o data/raw/2015-01-01-15.json.gz
./scripts/run_job.sh all --date=2015-01-01
```

For a full day, place all 24 files named `YYYY-MM-DD-0.json.gz` through `YYYY-MM-DD-23.json.gz` in `data/raw/`. The log reports how many hours were available. A partial input produces a partial-day total. Adding hours and rerunning `all` replaces that day's results. The date refers to UTC.

### Verified sample

The 15:00 UTC archive on January 1, 2015 contains 11,351 records. The four selected types account for 8,064 events: 5,815 pushes, 1,230 watches, 545 issue events and 474 pull-request events. The [sample Parquet partition](examples/output/event_date=2015-01-01/metrics.parquet) contains the daily volume, hourly breakdown and both leaderboards for this hour. The [Docker verification run](https://github.com/SteamyCutie/github-events-analytics/actions/runs/46032254972) reconciled all four metrics against the archive.

## Stages

```bash
./scripts/run_job.sh ingest --date=2025-06-01
./scripts/run_job.sh transform --date=2025-06-01
./scripts/run_job.sh aggregate --date=2025-06-01
```

| Stage | Reads | Writes under `data/` |
|---|---|---|
| Ingest | Hourly gzip files for the requested date | `staging/ingested/archive_date=YYYY-MM-DD/` |
| Transform | The ingested partition | `staging/clean/event_date=YYYY-MM-DD/` |
| Aggregate | The clean partition | `output/event_date=YYYY-MM-DD/` |

Ingestion uses an explicit nested schema. Each GH Archive line contains one JSON event. For a source containing one pretty-printed document or JSON array per file, pass `--multiline` at ingestion. The normalized rows include repository, actor, optional organization, PR number and issue label names.

Transformation retains pushes (content), pull requests and issues (collaboration), and watches (passive). It removes malformed rows, blank IDs or identities, invalid timestamps and events outside the requested UTC day. Duplicate IDs have a deterministic winner based on event time and projected attributes. The bot flag recognizes the GitHub App account suffix `[bot]`. Automated activity under ordinary usernames counts as human under this convention.

## Read the metrics

The output table has one row per metric and dimension combination. The partition supplies `event_date`. Columns unused by a metric are null.

| Metric | Dimensions | Meaning of `count` |
|---|---|---|
| `daily_volume` | Date | All qualifying distinct events |
| `hourly_activity` | Event type, UTC hour, bot flag | Qualifying events in the bucket |
| `top_repo` | Repository, rank | Events attributed to the repository |
| `top_actor` | Actor, rank | Events attributed to the actor |

Read the output root for partition discovery. For example:

```bash
docker compose run --rm spark spark-sql --master 'local[2]' -e \
  "SELECT event_date, rank, repo, count FROM parquet.\`data/output\` WHERE metric='top_repo' ORDER BY event_date, rank"
```

A tie goes to the alphabetically earlier name. Hourly output includes observed buckets only. `daily_volume` is zero when files exist but no records qualify. With no source files the job exits with an error and preserves existing output.

## Operation and verification

Paths, shuffle partitions and the leaderboard limit are set in [config/job_config.yaml](config/job_config.yaml). The image includes this configuration. Rebuild after editing it, or mount a replacement file and pass `--config`. Stage dependencies are persisted, so a completed ingestion can feed multiple independent downstream runs.

Writers take a per-date Linux file lock on the shared staging volume. Each stage writes a temporary directory before swapping in the replacement. An interrupted swap preserves the previous partition for restoration on the next run. External readers can briefly see a missing partition during a replacement. This publication protocol targets a local Docker volume with POSIX rename and locking semantics.

```bash
docker compose run --rm spark python -m unittest discover -s tests -v
docker compose run --rm spark spark-submit --master 'local[2]' scripts/verify_hour.py data/raw/2015-01-01-15.json.gz
```

The fixture covers nested extraction, malformed input, timestamp filtering, deduplication, bot flags, tied rankings, independent stage runs, repeated runs and replacement with an empty day. The second command checks the single-hour example with independent Python counters. CI builds the image, runs both checks and uploads the resulting Parquet partition.

Data source and file format: [GH Archive](https://www.gharchive.org/) and [Spark JSON data source](https://spark.apache.org/docs/3.5.8/sql-data-sources-json.html).
