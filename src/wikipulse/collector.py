from __future__ import annotations

import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Callable

from wikipulse.archive import archive_events, now_utc_iso
from wikipulse.models import EventRecord, make_record, parse_sse, parse_timestamp

EVENTSTREAMS_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
RECENT_CHANGES_API_URL = "https://ro.wikipedia.org/w/api.php"
USER_AGENT = os.environ.get(
    "WIKIPULSE_USER_AGENT",
    "WikiPulse/0.1 (educational project; configure WIKIPULSE_USER_AGENT with contact details)",
)
MAX_HISTORY_DAYS = 7


def _read_last_event_id(state_file: Path | None) -> str | None:
    if state_file is None or not state_file.exists():
        return None
    return state_file.read_text(encoding="utf-8").strip() or None


def _save_last_event_id(state_file: Path | None, event_id: str | None) -> None:
    if state_file is None or event_id is None:
        return
    state_file.parent.mkdir(parents=True, exist_ok=True)
    temporary = state_file.with_suffix(state_file.suffix + ".tmp")
    temporary.write_text(event_id, encoding="utf-8")
    try:
        temporary.replace(state_file)
    except PermissionError:
        # Docker Desktop bind mounts on Windows can refuse renames onto an existing file.
        state_file.write_text(event_id, encoding="utf-8")
        temporary.unlink(missing_ok=True)


def _collection_range(
    days: int,
    since: datetime | None,
    until: datetime | None,
) -> tuple[datetime, datetime]:
    if not 1 <= days <= MAX_HISTORY_DAYS:
        raise ValueError(f"days must be between 1 and {MAX_HISTORY_DAYS}")
    end = until or datetime.now(timezone.utc)
    if end.tzinfo is None:
        end = end.replace(tzinfo=timezone.utc)
    end = end.astimezone(timezone.utc)
    start = since or end - timedelta(days=days)
    if start.tzinfo is None:
        start = start.replace(tzinfo=timezone.utc)
    start = start.astimezone(timezone.utc)
    if start >= end:
        raise ValueError("since must be earlier than until")
    if end - start > timedelta(days=MAX_HISTORY_DAYS):
        raise ValueError(f"requested range exceeds the {MAX_HISTORY_DAYS}-day demo window")
    return start, end


def _matches_wiki(event: dict, wiki: str) -> bool:
    wiki_matches = event.get("wiki") == wiki or (
        wiki == "rowiki" and event.get("server_name") == "ro.wikipedia.org"
    )
    return wiki_matches and event.get("type") in (None, "edit", "new")


def collect_history(
    archive_root: str | Path,
    days: int = 7,
    since: datetime | None = None,
    until: datetime | None = None,
    state_file: str | Path | None = None,
    resume: bool = False,
    wiki: str = "rowiki",
    on_record: Callable[[EventRecord], None] | None = None,
) -> int:
    start, end = _collection_range(days, since, until)

    try:
        import requests
    except ImportError as error:
        raise RuntimeError("Install project dependencies with `python -m pip install -e .`") from error

    headers = {"Accept": "text/event-stream", "User-Agent": USER_AGENT}
    checkpoint = Path(state_file) if state_file is not None else None
    last_event_id = _read_last_event_id(checkpoint) if resume else None
    if last_event_id:
        headers["Last-Event-ID"] = last_event_id

    count = 0
    response = requests.get(
        EVENTSTREAMS_URL,
        params={"since": start.isoformat()},
        headers=headers,
        stream=True,
        timeout=(10, 60),
    )
    try:
        response.raise_for_status()
        pending: list[EventRecord] = []

        def commit_pending() -> None:
            nonlocal count, pending
            current = pending
            if not current:
                return
            count += archive_events(current, archive_root)
            pending = []
            _save_last_event_id(checkpoint, last_event_id)
            if on_record:
                for item in current:
                    on_record(item)

        try:
            for source_id, data in parse_sse(response.iter_lines()):
                try:
                    payload = json.loads(data)
                    if not isinstance(payload, dict):
                        raise ValueError("SSE data must decode to a JSON object")
                    record = make_record(source_id, payload)
                except (json.JSONDecodeError, ValueError) as error:
                    raise ValueError(f"Invalid EventStreams event: {error}") from error

                event_timestamp = parse_timestamp(record.timestamp)
                if event_timestamp < start:
                    continue
                if event_timestamp > end:
                    break
                if not _matches_wiki(payload, wiki):
                    continue

                pending.append(record)
                last_event_id = source_id or last_event_id
                if len(pending) >= 500:
                    commit_pending()
        except Exception:
            if pending:
                commit_pending()
            else:
                _save_last_event_id(checkpoint, last_event_id)
            raise

        commit_pending()
        _save_last_event_id(checkpoint, last_event_id)
    finally:
        response.close()
    return count


def _recent_change_event(change: dict, wiki: str) -> dict:
    return {
        "id": change.get("rcid"),
        "wiki": wiki,
        "server_name": "ro.wikipedia.org" if wiki == "rowiki" else None,
        "timestamp": change["timestamp"],
        "title": change["title"],
        "user": change.get("user", ""),
        "bot": bool(change.get("bot", False)),
        "type": change.get("type", "edit"),
        "namespace": change.get("ns"),
        "comment": change.get("comment", ""),
        "tags": change.get("tags", []),
        "length": {
            "old": change.get("oldlen"),
            "new": change.get("newlen"),
        },
        "revision": {
            "old": change.get("old_revid"),
            "new": change.get("revid"),
        },
        "raw_change": change,
    }


def collect_recent_changes(
    archive_root: str | Path,
    days: int = 7,
    since: datetime | None = None,
    until: datetime | None = None,
    wiki: str = "rowiki",
    on_record: Callable[[EventRecord], None] | None = None,
) -> int:
    start, end = _collection_range(days, since, until)
    try:
        import requests
    except ImportError as error:
        raise RuntimeError("Install project dependencies with `python -m pip install -e .`") from error

    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})
    params = {
        "action": "query",
        "list": "recentchanges",
        "rcstart": start.isoformat(),
        "rcend": end.isoformat(),
        "rcdir": "newer",
        "rcprop": "title|timestamp|ids|sizes|flags|user|comment|tags",
        "rctype": "edit|new",
        "rclimit": "max",
        "format": "json",
        "formatversion": "2",
    }
    count = 0
    try:
        while True:
            for attempt in range(6):
                response = session.get(RECENT_CHANGES_API_URL, params=params, timeout=(10, 60))
                if response.status_code != 429 or attempt == 5:
                    break
                retry_after = response.headers.get("Retry-After", "60")
                response.close()
                try:
                    delay = float(retry_after)
                except ValueError:
                    delay = (parsedate_to_datetime(retry_after) - datetime.now(timezone.utc)).total_seconds()
                delay = max(1.0, delay)
                print(
                    f"RecentChanges rate limit; waiting {delay:.0f}s before retrying the current page ({attempt + 1}/5)",
                    file=sys.stderr,
                )
                time.sleep(delay)
            try:
                response.raise_for_status()
                page = response.json()
            finally:
                response.close()
            if "error" in page:
                raise RuntimeError(f"MediaWiki RecentChanges API error: {page['error']}")
            changes = page.get("query", {}).get("recentchanges")
            if not isinstance(changes, list):
                raise ValueError("RecentChanges API response has no recentchanges list")
            records = [
                make_record(
                    f"{wiki}:rc:{change['rcid']}" if change.get("rcid") is not None else None,
                    _recent_change_event(change, wiki),
                )
                for change in changes
                if change.get("timestamp") and change.get("title")
            ]
            if records:
                count += archive_events(records, archive_root)
                if on_record:
                    for record in records:
                        on_record(record)
            continuation = page.get("continue")
            if not continuation:
                break
            params.update(continuation)
            time.sleep(1)
    finally:
        session.close()
    return count


def listen_live(
    archive_root: str | Path,
    state_file: str | Path,
    wiki: str = "rowiki",
    on_record: Callable[[EventRecord], None] | None = None,
    max_retries: int | None = None,
) -> None:
    try:
        import requests
    except ImportError as error:
        raise RuntimeError("Install project dependencies with `python -m pip install -e .`") from error

    checkpoint = Path(state_file)
    retries = 0
    while max_retries is None or retries <= max_retries:
        headers = {"Accept": "text/event-stream", "User-Agent": USER_AGENT}
        last_event_id = _read_last_event_id(checkpoint)
        if last_event_id:
            headers["Last-Event-ID"] = last_event_id
        response = None
        try:
            response = requests.get(
                EVENTSTREAMS_URL,
                headers=headers,
                stream=True,
                timeout=(10, 60),
            )
            response.raise_for_status()
            for source_id, data in parse_sse(response.iter_lines()):
                try:
                    payload = json.loads(data)
                    if not isinstance(payload, dict):
                        raise ValueError("SSE data must decode to a JSON object")
                except (json.JSONDecodeError, ValueError) as error:
                    raise ValueError(f"Invalid EventStreams event: {error}") from error
                if not _matches_wiki(payload, wiki):
                    if source_id:
                        _save_last_event_id(checkpoint, source_id)
                    continue
                record = make_record(source_id, payload)
                archive_events([record], archive_root)
                if source_id:
                    _save_last_event_id(checkpoint, source_id)
                if on_record:
                    on_record(record)
                retries = 0
            raise requests.ConnectionError("EventStreams connection closed")
        except requests.RequestException as error:
            retries += 1
            if max_retries is not None and retries > max_retries:
                raise
            print(f"EventStreams disconnected; reconnecting ({retries}): {error}", file=sys.stderr)
            time.sleep(min(2 ** min(retries - 1, 5), 30))
        finally:
            if response is not None:
                response.close()


def default_archive_path() -> Path:
    return Path(os.environ.get("WIKIPULSE_ARCHIVE_PATH", "data/archive"))


def collect_with_retry(
    archive_root: str | Path,
    days: int = 7,
    max_retries: int = 5,
    since: datetime | None = None,
    until: datetime | None = None,
    resume: bool = False,
    source: str = "recentchanges",
    wiki: str = "rowiki",
    on_record: Callable[[EventRecord], None] | None = None,
) -> int:
    if max_retries < 0:
        raise ValueError("max_retries must be non-negative")
    try:
        import requests
    except ImportError as error:
        raise RuntimeError("Install project dependencies with `python -m pip install -e .`") from error
    state_file = Path(os.environ.get("WIKIPULSE_STATE_PATH", "data/state/last_event_id.txt"))
    if source not in ("recentchanges", "eventstreams"):
        raise ValueError("source must be 'recentchanges' or 'eventstreams'")
    if source == "recentchanges":
        start, end = _collection_range(days, since, until)
        collect = lambda: collect_recent_changes(
            archive_root,
            days=days,
            since=start,
            until=end,
            wiki=wiki,
            on_record=on_record,
        )
    else:
        start, end = _collection_range(days, since, until)
        collect = lambda: collect_history(
            archive_root,
            days=days,
            since=start,
            until=end,
            state_file=state_file,
            resume=resume,
            wiki=wiki,
            on_record=on_record,
        )
    for attempt in range(max_retries + 1):
        try:
            if attempt and source == "eventstreams":
                return collect_history(
                    archive_root,
                    days=days,
                    since=start,
                    until=end,
                    state_file=state_file,
                    resume=True,
                    wiki=wiki,
                    on_record=on_record,
                )
            return collect()
        except requests.RequestException as error:
            retryable = not isinstance(error, requests.HTTPError) or (
                error.response is not None
                and (error.response.status_code >= 500 or error.response.status_code == 429)
            )
            if not retryable or attempt >= max_retries:
                raise
            print(
                f"{source} connection failed; retrying ({attempt + 1}/{max_retries}): {error}",
                file=sys.stderr,
            )
            time.sleep(min(2**attempt, 30))
    raise RuntimeError("Collector retry loop ended unexpectedly")


def utc_range(days: int, now: datetime | None = None) -> tuple[datetime, datetime]:
    end = now or datetime.now(timezone.utc)
    if end.tzinfo is None:
        end = end.replace(tzinfo=timezone.utc)
    end = end.astimezone(timezone.utc)
    return end - timedelta(days=days), end


def format_timestamp(value: str) -> datetime:
    return parse_timestamp(value)


def collected_at_now() -> str:
    return now_utc_iso()
