import gzip
import json
import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession

from pipeline import run


class PipelineTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("pipeline-test")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_standalone_stages_rerun_and_empty_replacement(self):
        day = "2025-06-01"
        with tempfile.TemporaryDirectory() as folder:
            base = Path(folder)
            cfg = dict(raw=folder, staging=str(base/"stage"), output=str(base/"out"), top_n=1)
            def event(i, kind, login="sam", repo="a/r", **extra):
                return dict(id=str(i), type=kind, actor={"login": login}, repo={"name": repo},
                            created_at=day + "T05:20:00Z", **extra)

            pr = event(2, "PullRequestEvent", "ci[bot]", "b/r", payload={"number": 7})
            rows = [event(1, "PushEvent"), event(1, "PushEvent"), pr,
                    event(3, "IssuesEvent", payload={"issue":{"labels":[{"name":"docs"}]}}),
                    event(4, "WatchEvent", "ci[bot]", "b/r"), event(5, "ForkEvent"),
                    event(6, "PushEvent", " "), dict(pr, id="7", created_at="invalid"),
                    dict(pr, id="8", created_at="2025-06-02T00:00:00Z")]
            source = base / f"{day}-5.json.gz"
            with gzip.open(source, "wt") as f:
                f.write("\n".join(map(json.dumps, rows)) + "\n{broken\n")
            for stage in ("ingest", "transform", "aggregate"):
                run(self.spark, stage, day, cfg)
            clean = self.spark.read.parquet(str(base/"stage"/"clean"))
            found = {r.event_id: r for r in clean.collect()}
            self.assertEqual(set(found), {"1", "2", "3", "4"})
            self.assertEqual((found["2"].is_bot, found["2"].pr_number), (True, 7))
            self.assertEqual(found["3"].issue_labels, ["docs"])
            self.assertEqual(found["4"].event_category, "passive")
            self.assertEqual(str(found["1"].event_date), day)

            def result():
                return self.spark.read.parquet(str(base/"out")).orderBy("metric", "event_type").collect()
            first = result()
            self.assertEqual(next(r["count"] for r in first if r.metric == "daily_volume"), 4)
            self.assertEqual(next(r.repo for r in first if r.metric == "top_repo"), "a/r")
            self.assertEqual(next(r.actor for r in first if r.metric == "top_actor"), "ci[bot]")
            self.assertEqual(sum(r["count"] for r in first if r.metric == "hourly_activity"), 4)
            run(self.spark, "all", day, cfg)
            self.assertEqual(result(), first)
            with gzip.open(source, "wt") as f:
                json.dump([event(9, "ForkEvent")], f, indent=2)
            run(self.spark, "all", day, cfg, multiline=True)
            self.assertEqual([(r.metric, r["count"]) for r in result()], [("daily_volume", 0)])
            with self.assertRaises(FileNotFoundError):
                run(self.spark, "ingest", "2025-06-02", cfg)
            self.assertEqual(result()[0]["count"], 0)
