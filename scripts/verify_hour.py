"""Independently reconcile all four metrics for the single-hour example."""
import argparse
import gzip
import json
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("archive", type=Path)
    args = parser.parse_args()
    day = args.archive.name[:10]
    seen, hourly, repos, actors = set(), Counter(), Counter(), Counter()
    with gzip.open(args.archive, "rt") as stream:
        for line in stream:
            e = json.loads(line)
            if e["type"] not in ("PushEvent", "PullRequestEvent", "IssuesEvent", "WatchEvent"):
                continue
            time = datetime.fromisoformat(e["created_at"].replace("Z", "+00:00")).astimezone(timezone.utc)
            if time.date().isoformat() != day or e["id"] in seen:
                continue
            repo, actor = e["repo"]["name"].strip(), e["actor"]["login"].strip()
            if not repo or not actor:
                continue
            seen.add(e["id"])
            hourly[e["type"], time.hour, actor.lower().endswith("[bot]")] += 1
            repos[repo] += 1
            actors[actor] += 1
    spark = SparkSession.builder.getOrCreate()
    try:
        rows = spark.read.parquet("data/output/event_date=" + day).collect()
        assert [r["count"] for r in rows if r.metric == "daily_volume"] == [len(seen)]
        assert {(r.event_type, r.event_hour, r.is_bot): r["count"] for r in rows
                if r.metric == "hourly_activity"} == dict(hourly)
        for field, counts in [("repo", repos), ("actor", actors)]:
            actual = sorted((r.rank, r[field], r["count"]) for r in rows if r.metric == "top_" + field)
            expected = sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:10]
            assert actual == [(i, k, v) for i, (k, v) in enumerate(expected, 1)]
        print(f"Reconciled {len(seen):,} selected events and {len(rows)} metric rows.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
