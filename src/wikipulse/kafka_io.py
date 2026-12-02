from __future__ import annotations

import json
import os
from typing import Iterable

from wikipulse.models import EventRecord


class KafkaPublisher:
    def __init__(self, bootstrap_servers: str | None = None) -> None:
        try:
            from confluent_kafka import Producer
        except ImportError as error:
            raise RuntimeError("Install project dependencies with `python -m pip install -e .`") from error
        self._errors: list[str] = []
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers or os.environ.get(
                    "KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"
                ),
                "client.id": "wikipulse",
                "enable.idempotence": True,
            }
        )
        redis_url = os.environ.get("REDIS_URL")
        self._redis = None
        if redis_url:
            import redis

            self._redis = redis.Redis.from_url(redis_url)

    def _delivery(self, error, message) -> None:
        if error is not None:
            self._errors.append(str(error))
        elif self._redis is not None:
            try:
                self._redis.incr("wikipulse:metrics:events_published")
            except Exception as failure:
                self._errors.append(f"Kafka delivered but Redis metrics update failed: {failure}")

    def publish(self, topic: str, record: EventRecord) -> None:
        self._producer.produce(
            topic=topic,
            key=record.event_id.encode("utf-8"),
            value=json.dumps(record.to_dict(), ensure_ascii=False).encode("utf-8"),
            on_delivery=self._delivery,
        )
        self._producer.poll(0)
        if self._errors:
            raise RuntimeError(f"Kafka delivery failed: {self._errors.pop(0)}")

    def flush(self) -> None:
        remaining = self._producer.flush(30)
        if remaining:
            raise TimeoutError(f"{remaining} Kafka message(s) were not delivered before timeout")
        if self._errors:
            raise RuntimeError(f"Kafka delivery failed: {self._errors.pop(0)}")


class StreamOffsetCommitter:
    """Commits Spark-processed offsets to a Kafka consumer group so lag is visible to kafka-exporter."""

    def __init__(self, bootstrap_servers: str, group_id: str) -> None:
        from confluent_kafka import Consumer

        self._consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": group_id,
                "enable.auto.commit": False,
            }
        )

    def commit(self, topic: str, next_offsets: dict[int, int]) -> None:
        if not next_offsets:
            return
        from confluent_kafka import TopicPartition

        self._consumer.commit(
            offsets=[TopicPartition(topic, int(partition), int(offset)) for partition, offset in next_offsets.items()],
            asynchronous=False,
        )

    def close(self) -> None:
        self._consumer.close()


def publish_records(topic: str, records: Iterable[EventRecord], bootstrap_servers: str | None = None) -> int:
    publisher = KafkaPublisher(bootstrap_servers)
    count = 0
    try:
        for record in records:
            publisher.publish(topic, record)
            count += 1
    finally:
        publisher.flush()
    return count
