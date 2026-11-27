from pyspark.sql import Window, functions as F

CATEGORIES = {"PushEvent": "content", "PullRequestEvent": "collaboration",
              "IssuesEvent": "collaboration", "WatchEvent": "passive"}


def clean(rows, day):
    categories = F.create_map(*[F.lit(value) for pair in CATEGORIES.items() for value in pair])
    events = (rows.filter(~F.col("malformed")).drop("malformed")
              .withColumn("event_time", F.expr("try_cast(created_at AS timestamp)"))
              .drop("created_at")
              .withColumn("event_date", F.to_date("event_time"))
              .filter(F.col("event_date") == F.lit(day).cast("date"))
              .filter(F.col("event_type").isin(list(CATEGORIES))))
    for field in ("event_id", "repo", "actor"):
        events = events.withColumn(field, F.trim(field)).filter(F.length(field) > 0)
    events = (events.withColumn("event_hour", F.hour("event_time"))
              .withColumn("is_bot", F.lower("actor").endswith("[bot]"))
              .withColumn("event_category", categories[F.col("event_type")]))
    # Stable winner even if copies of an ID disagree across hourly files.
    ordering = [F.col(c).asc_nulls_last() for c in
                ("event_time", "repo", "actor", "event_type", "org", "pr_number", "issue_labels")]
    window = Window.partitionBy("event_id").orderBy(*ordering)
    return events.withColumn("_rank", F.row_number().over(window)).filter("_rank = 1").drop("_rank")
