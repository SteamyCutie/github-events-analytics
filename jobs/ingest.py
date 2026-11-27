from pyspark.sql import functions as F

SCHEMA = """
    id STRING, type STRING, created_at STRING, repo STRUCT<name:STRING>,
    actor STRUCT<login:STRING>, org STRUCT<login:STRING>,
    payload STRUCT<number:INT,pull_request:STRUCT<number:INT>,
                   issue:STRUCT<labels:ARRAY<STRUCT<name:STRING>>>>,
    _corrupt_record STRING
"""


def read_events(spark, paths, multiline=False):
    rows = (spark.read.schema(SCHEMA).option("mode", "PERMISSIVE")
            .option("multiLine", multiline).json([str(p) for p in paths]))
    return rows.select(
        F.col("id").alias("event_id"), F.col("type").alias("event_type"), "created_at",
        F.col("repo.name").alias("repo"), F.col("actor.login").alias("actor"),
        F.col("org.login").alias("org"),
        F.when(F.col("type") == "PullRequestEvent",
               F.coalesce("payload.pull_request.number", "payload.number")).alias("pr_number"),
        F.col("payload.issue.labels.name").alias("issue_labels"),
        F.col("_corrupt_record").isNotNull().alias("malformed"),
    )
