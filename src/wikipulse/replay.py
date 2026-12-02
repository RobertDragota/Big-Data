from __future__ import annotations

import time
from pathlib import Path
from typing import Callable, Iterable

from wikipulse.archive import read_archive
from wikipulse.kafka_io import KafkaPublisher
from wikipulse.models import EventRecord, parse_timestamp


def replay_records(
    records: Iterable[EventRecord],
    publish: Callable[[EventRecord], None],
    rate_multiplier: float = 60.0,
    max_delay_seconds: float = 2.0,
    limit: int | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    if rate_multiplier <= 0:
        raise ValueError("rate_multiplier must be positive")
    if max_delay_seconds < 0:
        raise ValueError("max_delay_seconds must be non-negative")

    count = 0
    previous_timestamp = None
    for record in records:
        timestamp = parse_timestamp(record.timestamp)
        if previous_timestamp is not None:
            gap = max(0.0, (timestamp - previous_timestamp).total_seconds())
            delay = min(gap / rate_multiplier, max_delay_seconds)
            if delay:
                sleep(delay)
        publish(record)
        count += 1
        previous_timestamp = timestamp
        if limit is not None and count >= limit:
            break
    return count


def replay_archive(
    archive_path: str | Path,
    topic: str = "wikipulse.recentchange",
    bootstrap_servers: str | None = None,
    rate_multiplier: float = 60.0,
    max_delay_seconds: float = 2.0,
    limit: int | None = None,
) -> int:
    publisher = KafkaPublisher(bootstrap_servers)
    try:
        return replay_records(
            read_archive(archive_path),
            lambda record: publisher.publish(topic, record),
            rate_multiplier=rate_multiplier,
            max_delay_seconds=max_delay_seconds,
            limit=limit,
        )
    finally:
        publisher.flush()
