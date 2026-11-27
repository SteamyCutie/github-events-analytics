"""Run a UTC date through one or more Spark stages on a local mounted volume."""
import argparse
import fcntl
import shutil
from contextlib import contextmanager
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import yaml
from pyspark.sql import SparkSession

from jobs.aggregate import metrics
from jobs.ingest import read_events
from jobs.transform import clean


@contextmanager
def date_lock(staging, day):
    locks = staging / ".locks"
    locks.mkdir(parents=True, exist_ok=True)
    with (locks / day).open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        yield


def restore(target):
    backup = target.with_name("." + target.name + ".previous")
    if backup.exists():
        if target.exists():
            shutil.rmtree(backup)
        else:
            backup.rename(target)
    return backup


def publish(frame, target):
    target.parent.mkdir(parents=True, exist_ok=True)
    backup = restore(target)
    with TemporaryDirectory(dir=target.parent, prefix=".writing-") as folder:
        ready = Path(folder) / "ready"
        frame.write.parquet(str(ready))
        if target.exists():
            target.rename(backup)
        try:
            ready.rename(target)
        finally:
            restore(target)


def run(spark, stage, day, config, multiline=False):
    staging, output = Path(config["staging"]).resolve(), Path(config["output"]).resolve()
    part = "event_date=" + day
    raw_part = staging / "ingested" / ("archive_date=" + day)
    clean_part = staging / "clean" / part
    final_part = output / part
    with date_lock(staging, day):
        for target in (raw_part, clean_part, final_part):
            restore(target)
        if stage in ("ingest", "all"):
            raw = Path(config["raw"]).resolve()
            paths = [raw / f"{day}-{hour}.json.gz" for hour in range(24)]
            available = [p for p in paths if p.is_file()]
            if not available:
                raise FileNotFoundError(f"No hourly archives for {day} in {raw}")
            print(f"Ingesting {len(available)}/24 hourly archives for {day}", flush=True)
            publish(read_events(spark, available, multiline), raw_part)
        if stage in ("transform", "all"):
            events = clean(spark.read.parquet(str(raw_part)), day)
            publish(events.drop("event_date"), clean_part)
        if stage in ("aggregate", "all"):
            events = spark.read.parquet(str(clean_part)).cache()
            try:
                publish(metrics(events, config["top_n"]).coalesce(1), final_part)
            finally:
                events.unpersist()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=("ingest", "transform", "aggregate", "all"))
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--config", type=Path, default=Path("config/job_config.yaml"))
    parser.add_argument("--multiline", action="store_true", help="Read one JSON document/array per file")
    args = parser.parse_args()
    config = yaml.safe_load(args.config.read_text())
    if min(config["top_n"], config["shuffle_partitions"]) < 1:
        parser.error("top_n and shuffle_partitions must be positive")
    spark = (SparkSession.builder.appName(f"gharchive-{args.stage}-{args.date}")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", config["shuffle_partitions"]).getOrCreate())
    try:
        run(spark, args.stage, args.date.isoformat(), config, args.multiline)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
