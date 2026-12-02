from __future__ import annotations

import gzip
import json
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Iterator

from wikipulse.models import EventRecord, parse_timestamp


def archive_events(
    events: Iterable[EventRecord], archive_root: str | Path
) -> int:
    root = Path(archive_root)
    buckets: dict[Path, list[EventRecord]] = defaultdict(list)

    for event in events:
        timestamp = parse_timestamp(event.timestamp)
        path = (
            root
            / f"year={timestamp:%Y}"
            / f"month={timestamp:%m}"
            / f"day={timestamp:%d}"
            / f"hour={timestamp:%H}"
            / "events.jsonl.gz"
        )
        buckets[path].append(event)

    for path, records in buckets.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("ab") as raw_file:
            with gzip.GzipFile(fileobj=raw_file, mode="ab", mtime=0) as compressed:
                for event in records:
                    line = json.dumps(event.to_dict(), ensure_ascii=False, separators=(",", ":"))
                    compressed.write((line + "\n").encode("utf-8"))
    return sum(len(records) for records in buckets.values())


def read_archive(path: str | Path) -> Iterator[EventRecord]:
    archive_path = Path(path)
    files = sorted(archive_path.rglob("*.jsonl.gz")) if archive_path.is_dir() else [archive_path]
    if not files:
        raise FileNotFoundError(f"No .jsonl.gz archive files found under {archive_path}")

    for file_path in files:
        with gzip.open(file_path, "rt", encoding="utf-8") as source:
            for line_number, line in enumerate(source, start=1):
                if not line.strip():
                    continue
                try:
                    yield EventRecord.from_dict(json.loads(line))
                except (json.JSONDecodeError, KeyError, TypeError, ValueError) as error:
                    raise ValueError(f"Invalid archive record at {file_path}:{line_number}: {error}") from error


def now_utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()
