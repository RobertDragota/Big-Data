from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any


def parse_timestamp(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError(f"Invalid ISO-8601 timestamp: {value!r}") from error
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


@dataclass(frozen=True)
class EventRecord:
    event_id: str
    timestamp: str
    collected_at: str
    event: dict[str, Any]
    source_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "timestamp": self.timestamp,
            "collected_at": self.collected_at,
            "source_id": self.source_id,
            "event": self.event,
        }

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> EventRecord:
        event = value["event"]
        if not isinstance(event, dict):
            raise TypeError("event must be a JSON object")
        return cls(
            event_id=str(value["event_id"]),
            timestamp=str(value["timestamp"]),
            collected_at=str(value["collected_at"]),
            event=event,
            source_id=str(value["source_id"]) if value.get("source_id") is not None else None,
        )


def make_record(
    event_id: str | None,
    event: dict[str, Any],
    collected_at: datetime | None = None,
) -> EventRecord:
    timestamp = event.get("timestamp")
    if isinstance(timestamp, (int, float)) and not isinstance(timestamp, bool):
        event = {**event, "timestamp": datetime.fromtimestamp(timestamp, timezone.utc).isoformat()}
    event_json = json.dumps(event, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    canonical_id = event.get("id")
    stable_id = (
        str(canonical_id)
        if canonical_id is not None and str(canonical_id)
        else event_id or hashlib.sha256(event_json.encode("utf-8")).hexdigest()
    )
    timestamp = event.get("timestamp")
    if not isinstance(timestamp, str) or not timestamp:
        raise ValueError("Event is missing a timestamp")
    timestamp = parse_timestamp(timestamp).isoformat()
    received_at = collected_at or datetime.now(timezone.utc)
    if received_at.tzinfo is None:
        received_at = received_at.replace(tzinfo=timezone.utc)
    return EventRecord(
        event_id=stable_id,
        timestamp=timestamp,
        collected_at=received_at.astimezone(timezone.utc).isoformat(),
        event=event,
        source_id=event_id,
    )


def parse_sse(lines: Any):
    event_id: str | None = None
    data: list[str] = []
    for raw_line in lines:
        line = raw_line.decode("utf-8") if isinstance(raw_line, bytes) else raw_line
        line = line.rstrip("\r\n")
        if not line:
            if data:
                yield event_id, "\n".join(data)
            event_id = None
            data = []
            continue
        if line.startswith(":"):
            continue
        field, separator, value = line.partition(":")
        if not separator:
            value = ""
        elif value.startswith(" "):
            value = value[1:]
        if field == "id" and "\x00" not in value:
            event_id = value
        elif field == "data":
            data.append(value)
    if data:
        yield event_id, "\n".join(data)
