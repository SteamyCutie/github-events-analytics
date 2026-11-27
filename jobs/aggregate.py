from pyspark.sql import Window, functions as F


def metrics(events, top_n):
    """One tidy table. Unused dimensions are null for each metric."""
    hourly = (events.groupBy("event_type", "event_hour", "is_bot").count()
              .withColumn("metric", F.lit("hourly_activity")))
    total = events.agg(F.count("*").alias("count")).withColumn("metric", F.lit("daily_volume"))
    result = total.unionByName(hourly, allowMissingColumns=True)
    for entity in ("repo", "actor"):
        order = [F.desc("count"), F.asc(entity)]
        leaders = events.groupBy(entity).count().orderBy(*order).limit(top_n)
        ranked = (leaders.withColumn("rank", F.row_number().over(Window.orderBy(*order)))
                  .withColumn("metric", F.lit("top_" + entity)))
        result = result.unionByName(ranked, allowMissingColumns=True)
    return result.select("metric", "count", "event_type", "event_hour", "is_bot", "repo", "actor", "rank")
