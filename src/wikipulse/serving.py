from __future__ import annotations

import json
import os
import time
from collections import Counter


def redis_client():
    import redis

    url = os.environ.get("REDIS_URL", "redis://redis:6379/0")
    client = redis.Redis.from_url(url, decode_responses=True)
    client.ping()
    return client


def postgres_connection():
    import psycopg

    return psycopg.connect(
        os.environ.get("POSTGRES_URL", "postgresql://wikipulse:wikipulse@postgres:5432/wikipulse")
    )


def record_live_events(events, redis_store) -> int:
    now = time.time()
    titles: Counter[str] = Counter()
    latest_timestamp = None
    unique_count = 0
    for event_id, event_ts, title in events:
        if not event_id or not title:
            continue
        is_new = redis_store.set(f"wikipulse:seen:{event_id}", "1", nx=True, ex=172800)
        if not is_new:
            continue
        unique_count += 1
        titles[title] += 1
        if event_ts is not None and (latest_timestamp is None or event_ts.timestamp() > latest_timestamp):
            latest_timestamp = event_ts.timestamp()

    if unique_count:
        pipe = redis_store.pipeline()
        pipe.incrby("wikipulse:metrics:events_processed", unique_count)
        if latest_timestamp is not None:
            pipe.set("wikipulse:metrics:last_event_delay_seconds", max(0.0, now - latest_timestamp))
        current_minute = int(now // 60)
        minute_keys = [
            f"wikipulse:edits:minute:{minute}"
            for minute in range(current_minute - 14, current_minute + 1)
        ]
        for title, count in titles.items():
            pipe.zincrby(minute_keys[-1], count, title)
        pipe.expire(minute_keys[-1], 900)
        pipe.zunionstore("wikipulse:edits:recent", minute_keys)
        pipe.expire("wikipulse:edits:recent", 120)
        pipe.execute()
    return unique_count


def read_burst_rule() -> tuple[bool, int, float]:
    with postgres_connection() as connection:
        row = connection.execute(
            "SELECT enabled, parameters FROM rule_thresholds WHERE rule_name = %s",
            ("edit_burst",),
        ).fetchone()
    if row is None:
        raise RuntimeError("The edit_burst rule is missing from PostgreSQL; check database initialization.")
    parameters = row[1] if isinstance(row[1], dict) else json.loads(row[1])
    floor = int(parameters.get("floor", 5))
    multiplier = float(parameters.get("baseline_multiplier", 4))
    if floor < 1 or multiplier <= 0:
        raise ValueError("edit_burst floor and baseline_multiplier must be positive")
    return bool(row[0]), floor, multiplier


def persist_alert(
    alert_key: str,
    title: str,
    window_start,
    edit_count: int,
    threshold: int,
    redis_store,
) -> bool:
    if not redis_store.set(f"wikipulse:alert-dedup:{alert_key}", "1", nx=True, ex=86400):
        return False
    payload = {
        "key": alert_key,
        "title": title,
        "window_start": window_start.isoformat(),
        "edit_count": edit_count,
        "threshold": threshold,
    }
    try:
        with postgres_connection() as connection:
            connection.execute(
                """
                INSERT INTO alerts (alert_key, title, window_start, edit_count, threshold)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (alert_key) DO NOTHING
                """,
                (alert_key, title, window_start, edit_count, threshold),
            )
        pipe = redis_store.pipeline()
        pipe.lpush("wikipulse:alerts:recent", json.dumps(payload, ensure_ascii=False))
        pipe.ltrim("wikipulse:alerts:recent", 0, 99)
        pipe.expire("wikipulse:alerts:recent", 604800)
        pipe.incr("wikipulse:metrics:alerts")
        pipe.execute()
    except Exception:
        redis_store.delete(f"wikipulse:alert-dedup:{alert_key}")
        raise
    return True
