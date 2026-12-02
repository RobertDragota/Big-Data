from __future__ import annotations

import glob
import os
import sys

from wikipulse.spark_support import create_spark, delta_path


def _upsert_postgres_summaries(rows) -> None:
    import psycopg

    connection_string = os.environ.get(
        "POSTGRES_URL",
        "postgresql://wikipulse:wikipulse@postgres:5432/wikipulse",
    )
    statement = """
        INSERT INTO page_summary (title, usual_hourly_edits, p95_hourly_edits, hours_observed, refreshed_at)
        VALUES (%s, %s, %s, %s, NOW())
        ON CONFLICT (title) DO UPDATE SET
            usual_hourly_edits = EXCLUDED.usual_hourly_edits,
            p95_hourly_edits = EXCLUDED.p95_hourly_edits,
            hours_observed = EXCLUDED.hours_observed,
            refreshed_at = NOW()
    """
    with psycopg.connect(connection_string) as connection:
        with connection.cursor() as cursor:
            pending = []
            for row in rows:
                pending.append(
                    (
                        row.title,
                        float(row.usual_hourly_edits or 0),
                        float(row.p95_hourly_edits or 0),
                        int(row.hours_observed or 0),
                    )
                )
                if len(pending) >= 500:
                    cursor.executemany(statement, pending)
                    pending.clear()
            if pending:
                cursor.executemany(statement, pending)


def _upsert_postgres_hourly(rows) -> None:
    import psycopg

    connection_string = os.environ.get(
        "POSTGRES_URL",
        "postgresql://wikipulse:wikipulse@postgres:5432/wikipulse",
    )
    statement = """
        INSERT INTO page_hourly (title, hour, edit_count)
        VALUES (%s, %s, %s)
        ON CONFLICT (title, hour) DO UPDATE SET edit_count = EXCLUDED.edit_count
    """
    with psycopg.connect(connection_string) as connection:
        with connection.cursor() as cursor:
            pending = []
            for row in rows:
                pending.append((row.title, row.hour, int(row["count"])))
                if len(pending) >= 500:
                    cursor.executemany(statement, pending)
                    pending.clear()
            if pending:
                cursor.executemany(statement, pending)


def _optional_event_field(raw, path: str, data_type):
    from pyspark.sql import functions as F

    field = raw.schema
    for segment in path.split("."):
        if not hasattr(field, "fields"):
            return F.lit(None).cast(data_type)
        next_field = next((item for item in field.fields if item.name == segment), None)
        if next_field is None:
            return F.lit(None).cast(data_type)
        field = next_field.dataType
    return F.col(path).cast(data_type)


def run_batch(archive_root: str = "/data/archive") -> tuple[int, int]:
    archive_files = glob.glob(os.path.join(archive_root, "**", "*.jsonl.gz"), recursive=True)
    if not archive_files:
        raise FileNotFoundError(
            f"No archived .jsonl.gz events found in {archive_root}; run `wikipulse collect` first."
        )

    spark = create_spark("WikiPulse batch")
    try:
        from delta.tables import DeltaTable
        from pyspark.sql import functions as F

        bronze_path = delta_path("bronze_recentchange")
        silver_path = delta_path("silver_recentchange")
        hourly_path = delta_path("gold_hourly_counts")
        baseline_path = delta_path("gold_page_baselines")
        quarantine_path = delta_path("quarantine_recentchange")

        raw = spark.read.json(archive_files)
        bronze = raw.select(
            "event_id",
            "source_id",
            F.to_timestamp("timestamp").alias("event_ts"),
            F.to_timestamp("collected_at").alias("collected_at"),
            F.to_json("event").alias("raw_json"),
        ).dropDuplicates(["event_id"])

        if DeltaTable.isDeltaTable(spark, bronze_path):
            DeltaTable.forPath(spark, bronze_path).alias("target").merge(
                bronze.alias("source"), "target.event_id = source.event_id"
            ).whenNotMatchedInsertAll().execute()
        else:
            bronze.write.format("delta").mode("overwrite").save(bronze_path)

        events = raw.select(
            "event_id",
            F.to_timestamp(_optional_event_field(raw, "event.timestamp", "string")).alias("event_ts"),
            _optional_event_field(raw, "event.wiki", "string").alias("wiki"),
            _optional_event_field(raw, "event.title", "string").alias("title"),
            _optional_event_field(raw, "event.user", "string").alias("user"),
            F.coalesce(_optional_event_field(raw, "event.bot", "boolean"), F.lit(False)).alias("bot"),
            _optional_event_field(raw, "event.type", "string").alias("event_type"),
            _optional_event_field(raw, "event.namespace", "integer").alias("namespace"),
            _optional_event_field(raw, "event.length.old", "long").alias("old_length"),
            _optional_event_field(raw, "event.length.new", "long").alias("new_length"),
            _optional_event_field(raw, "event.revision.new", "long").alias("revision_id"),
            F.to_json("event").alias("raw_json"),
        )
        events = events.withColumn(
            "quarantine_reason",
            F.when(F.col("event_id").isNull(), "missing_event_id")
            .when(F.col("event_ts").isNull(), "missing_or_invalid_timestamp")
            .when(F.col("title").isNull() | (F.trim("title") == ""), "missing_title"),
        )
        invalid = events.where(F.col("quarantine_reason").isNotNull())
        if invalid.limit(1).count():
            invalid.write.format("delta").mode("append").save(quarantine_path)
        events = events.where(F.col("quarantine_reason").isNull()).drop("quarantine_reason")
        events = events.dropDuplicates(["event_id"])

        if DeltaTable.isDeltaTable(spark, silver_path):
            DeltaTable.forPath(spark, silver_path).alias("target").merge(
                events.alias("source"), "target.event_id = source.event_id"
            ).whenNotMatchedInsertAll().execute()
        else:
            events.dropDuplicates(["event_id"]).write.format("delta").mode("overwrite").save(silver_path)

        silver = spark.read.format("delta").load(silver_path)
        hourly = silver.groupBy("title", F.date_trunc("hour", "event_ts").alias("hour")).count()
        hourly.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(hourly_path)
        _upsert_postgres_hourly(hourly.orderBy("title", "hour").toLocalIterator())

        # "Usual" is edits per hour over the whole observed period, so quiet hours count as zero
        # and a page's own burst cannot inflate its baseline.
        span = hourly.agg(F.min("hour").alias("first"), F.max("hour").alias("last")).first()
        period_hours = 1 if span["first"] is None else int((span["last"] - span["first"]).total_seconds() // 3600) + 1
        baselines = hourly.groupBy("title").agg(
            (F.sum("count") / F.lit(float(period_hours))).alias("usual_hourly_edits"),
            F.expr("percentile_approx(count, 0.95)").alias("p95_hourly_edits"),
            F.count("*").alias("hours_observed"),
            F.max("hour").alias("last_updated"),
        )
        baselines.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(baseline_path)
        _upsert_postgres_summaries(baselines.orderBy("title").toLocalIterator())

        event_count = bronze.count()
        page_count = baselines.count()
        return event_count, page_count
    finally:
        spark.stop()


def main() -> int:
    try:
        events, pages = run_batch()
    except Exception as error:
        print(f"Batch processing failed: {error}", file=sys.stderr)
        return 1
    print(f"Processed {events} archived event(s) and refreshed {pages} page baseline(s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
