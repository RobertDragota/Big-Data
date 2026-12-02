from __future__ import annotations

import os
import time


def main() -> None:
    from prometheus_client import Gauge, start_http_server
    import redis

    published = Gauge("wikipulse_events_published_total", "Events accepted by the Kafka publisher")
    processed = Gauge("wikipulse_events_processed_total", "Unique events consumed from Kafka")
    alerts = Gauge("wikipulse_alerts_total", "WikiPulse alerts raised")
    delay = Gauge("wikipulse_last_event_delay_seconds", "Delay from event timestamp to processing")

    client = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://redis:6379/0"))
    client.ping()
    start_http_server(8000)
    while True:
        published.set(int(client.get("wikipulse:metrics:events_published") or 0))
        processed.set(int(client.get("wikipulse:metrics:events_processed") or 0))
        alerts.set(int(client.get("wikipulse:metrics:alerts") or 0))
        delay.set(float(client.get("wikipulse:metrics:last_event_delay_seconds") or 0))
        time.sleep(5)


if __name__ == "__main__":
    main()
