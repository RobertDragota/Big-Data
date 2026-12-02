from __future__ import annotations

import os
import sys
import time

from wikipulse.serving import (
    persist_alert,
    read_burst_rule,
    record_live_events,
    redis_client,
)
from wikipulse.spark_support import create_spark, delta_path


def _event_schema():
    from pyspark.sql.types import (
        BooleanType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    event = StructType(
        [
            StructField("timestamp", StringType()),
            StructField("wiki", StringType()),
            StructField("title", StringType()),
            StructField("user", StringType()),
            StructField("bot", BooleanType()),
        ]
    )
    return StructType(
        [
            StructField("event_id", StringType()),
            StructField("timestamp", StringType()),
            StructField("event", event),
        ]
    )


def _parsed_events(spark, kafka_source):
    from pyspark.sql import functions as F

    records = kafka_source.select(
        "partition",
        "offset",
        F.from_json(F.col("value").cast("string"), _event_schema()).alias("r"),
    )
    return records.select(
        "partition",
        "offset",
        F.col("r.event_id").alias("event_id"),
        F.to_timestamp(F.col("r.event.timestamp")).alias("event_ts"),
        F.col("r.event.title").alias("title"),
        F.col("r.event.wiki").alias("wiki"),
        F.coalesce(F.col("r.event.bot"), F.lit(False)).alias("bot"),
    ).dropna(subset=["event_id", "event_ts", "title"])


def _require_baselines(spark) -> None:
    from delta.tables import DeltaTable

    path = delta_path("gold_page_baselines")
    if not DeltaTable.isDeltaTable(spark, path):
        raise RuntimeError(
            "Page baselines are not in the lake yet. Run `docker compose --profile batch run --rm spark-batch` first."
        )


def run_stream() -> None:
    from pyspark.sql import functions as F

    from wikipulse.kafka_io import StreamOffsetCommitter

    spark = create_spark("WikiPulse edit stream")
    redis_store = redis_client()
    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.environ.get("KAFKA_TOPIC", "wikipulse.recentchange")
    committer = StreamOffsetCommitter(bootstrap_servers, os.environ.get("KAFKA_CONSUMER_GROUP", "wikipulse-stream"))

    def kafka_source(starting_offsets: str):
        return (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", bootstrap_servers)
            .option("subscribe", topic)
            .option("startingOffsets", starting_offsets)
            .option("failOnDataLoss", "false")
            .load()
        )

    try:
        _require_baselines(spark)
        events = _parsed_events(spark, kafka_source(os.environ.get("KAFKA_STARTING_OFFSETS", "latest")))

        def update_live(batch, batch_id: int) -> None:
            rows = (
                batch.select("event_id", "event_ts", "title")
                .toLocalIterator()
            )
            accepted = record_live_events(rows, redis_store)
            offsets = {
                row["partition"]: row["next_offset"]
                for row in batch.groupBy("partition").agg((F.max("offset") + 1).alias("next_offset")).collect()
            }
            try:
                committer.commit(topic, offsets)
            except Exception as error:
                print(f"Warning: could not commit consumer-lag offsets: {error}", file=sys.stderr, flush=True)
            if accepted:
                print(f"Microbatch {batch_id}: processed {accepted} unique event(s)", flush=True)

        live_query = (
            events.writeStream.outputMode("append")
            .foreachBatch(update_live)
            .option("checkpointLocation", "/data/checkpoints/live")
            .start()
        )

        burst_events = _parsed_events(spark, kafka_source(os.environ.get("BURST_STARTING_OFFSETS", "latest")))
        window_events = (
            burst_events.withWatermark("event_ts", "30 minutes")
            .dropDuplicates(["event_id", "event_ts"])
        )
        windows = (
            window_events
            .groupBy(F.window("event_ts", "10 minutes", "1 minute"), "title")
            .count()
        )

        def raise_burst_alerts(batch, batch_id: int) -> None:
            enabled, floor, multiplier = read_burst_rule()
            if not enabled:
                return
            from pyspark.sql.functions import broadcast

            baseline = spark.read.format("delta").load(delta_path("gold_page_baselines")).select(
                "title", "usual_hourly_edits"
            )
            qualified = (
                batch.join(broadcast(baseline), "title", "left")
                .withColumn(
                    "threshold",
                    F.greatest(
                        F.lit(floor),
                        F.ceil(F.coalesce(F.col("usual_hourly_edits"), F.lit(0.0)) * multiplier),
                    ),
                )
                .where(F.col("count") >= F.col("threshold"))
            )
            for row in qualified.select(
                "title", "window.start", "count", "threshold"
            ).toLocalIterator():
                start = row["start"]
                key = f"edit-burst:{row['title']}:{start.isoformat()}"
                if persist_alert(
                    key,
                    row["title"],
                    start,
                    int(row["count"]),
                    int(row["threshold"]),
                    redis_store,
                ):
                    print(f"Alert: {row['title']} reached {row['count']} edits (threshold {row['threshold']})", flush=True)

        burst_query = (
            windows.writeStream.outputMode("update")
            .foreachBatch(raise_burst_alerts)
            .option("checkpointLocation", "/data/checkpoints/bursts")
            .start()
        )
        while live_query.isActive and burst_query.isActive and (
            live_query.lastProgress is None or burst_query.lastProgress is None
        ):
            time.sleep(1)
        print("WikiPulse streaming queries are running", flush=True)
        spark.streams.awaitAnyTermination()
        if live_query.exception() is not None:
            raise RuntimeError(f"Live serving query failed: {live_query.exception()}")
        if burst_query.exception() is not None:
            raise RuntimeError(f"Burst detection query failed: {burst_query.exception()}")
    finally:
        committer.close()
        redis_store.close()
        spark.stop()


def main() -> int:
    try:
        run_stream()
    except Exception as error:
        print(f"Stream processing failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
