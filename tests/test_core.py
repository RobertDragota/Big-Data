from __future__ import annotations

import gzip
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock, patch
import sys
import types

from wikipulse.archive import archive_events, read_archive
from wikipulse.collector import _save_last_event_id, collect_history, collect_recent_changes
from wikipulse.models import make_record, parse_sse, parse_timestamp
from wikipulse.replay import replay_records
from wikipulse.serving import record_live_events


class EventParsingTests(unittest.TestCase):
    def test_sse_parses_id_multiline_data_and_ignores_comments(self):
        events = list(
            parse_sse(
                [
                    ": heartbeat\n",
                    "id: source-1\n",
                    "data: {\"title\":\n",
                    "data: \"Example\"}\n",
                    "\n",
                ]
            )
        )
        self.assertEqual(events, [("source-1", '{"title":\n"Example"}')])

    def test_sse_emits_final_event_without_trailing_blank_line(self):
        self.assertEqual(
            list(parse_sse(["id: source-2\n", "data: {}\n"])),
            [("source-2", "{}")],
        )

    def test_records_require_a_valid_timestamp(self):
        with self.assertRaisesRegex(ValueError, "missing a timestamp"):
            make_record("id", {"title": "No timestamp"})

    def test_naive_timestamps_are_treated_as_utc(self):
        self.assertEqual(
            parse_timestamp("2026-01-02T03:04:05").tzinfo,
            timezone.utc,
        )

    def test_eventstreams_unix_timestamp_is_normalized_for_archive_and_spark(self):
        event = {"id": 42, "timestamp": 1767323045, "title": "Example"}
        record = make_record("stream-offset", event)
        self.assertEqual(record.timestamp, "2026-01-02T03:04:05+00:00")
        self.assertEqual(record.event["timestamp"], record.timestamp)
        self.assertEqual(event["timestamp"], 1767323045)
        self.assertEqual(record.event_id, "42")

    def test_boolean_timestamp_is_not_accepted_as_unix_time(self):
        with self.assertRaisesRegex(ValueError, "missing a timestamp"):
            make_record("stream-offset", {"timestamp": True})

    def test_api_and_eventstream_records_share_the_mediawiki_change_id(self):
        event = {"id": 42, "timestamp": "2026-01-02T03:04:05Z", "title": "Example"}
        api_record = make_record("rowiki:rc:42", event)
        stream_record = make_record("eventstreams-offset", event)
        self.assertEqual(api_record.event_id, stream_record.event_id)
        self.assertEqual(stream_record.event_id, "42")
        self.assertEqual(stream_record.source_id, "eventstreams-offset")


class ArchiveAndReplayTests(unittest.TestCase):
    def test_archive_round_trip_and_partition_by_utc_hour(self):
        first = make_record(
            "id-1",
            {"timestamp": "2026-01-02T03:04:05Z", "title": "Example"},
            datetime(2026, 1, 2, 3, 5, tzinfo=timezone.utc),
        )
        second = make_record(
            "id-2",
            {"timestamp": "2026-01-02T04:04:05Z", "title": "Other"},
            datetime(2026, 1, 2, 4, 5, tzinfo=timezone.utc),
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.assertEqual(archive_events([first, second], root), 2)
            files = sorted(root.rglob("*.jsonl.gz"))
            self.assertEqual(len(files), 2)
            restored = list(read_archive(root))
        self.assertEqual([record.event_id for record in restored], ["id-1", "id-2"])
        self.assertEqual(restored[0].event["title"], "Example")

    def test_archive_append_is_readable_as_concatenated_gzip_members(self):
        record = make_record("id-1", {"timestamp": "2026-01-02T03:04:05Z"})
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            archive_events([record], root)
            archive_events([record], root)
            restored = list(read_archive(root))
            file_path = next(root.rglob("*.jsonl.gz"))
            with gzip.open(file_path, "rt", encoding="utf-8") as source:
                lines = [json.loads(line) for line in source]
        self.assertEqual(len(restored), 2)
        self.assertEqual(len(lines), 2)

    def test_replay_applies_rate_scaled_delay_and_limit(self):
        first = make_record("1", {"timestamp": "2026-01-02T03:00:00Z"})
        second = make_record("2", {"timestamp": "2026-01-02T03:00:10Z"})
        third = make_record("3", {"timestamp": "2026-01-02T03:00:20Z"})
        published = []
        delays = []
        count = replay_records(
            [first, second, third],
            published.append,
            rate_multiplier=2,
            max_delay_seconds=3,
            limit=2,
            sleep=delays.append,
        )
        self.assertEqual(count, 2)
        self.assertEqual([event.event_id for event in published], ["1", "2"])
        self.assertEqual(delays, [3])

    def test_replay_rejects_non_positive_rate(self):
        record = make_record("1", {"timestamp": "2026-01-02T03:00:00Z"})
        with self.assertRaisesRegex(ValueError, "rate_multiplier"):
            replay_records([record], lambda _: None, rate_multiplier=0)


class RedisServingTests(unittest.TestCase):
    def test_recent_edit_counts_use_expiring_minute_buckets(self):
        class FakePipeline:
            def __init__(self):
                self.commands = []

            def __getattr__(self, name):
                def record(*args):
                    self.commands.append((name, args))
                    return self

                return record

            def execute(self):
                return []

        class FakeRedis:
            def __init__(self):
                self.pipeline_result = FakePipeline()

            def set(self, *args, **kwargs):
                return True

            def pipeline(self):
                return self.pipeline_result

        store = FakeRedis()
        event_time = datetime.now(timezone.utc)
        count = record_live_events([("event-1", event_time, "Example")], store)
        commands = store.pipeline_result.commands
        bucket_updates = [args for name, args in commands if name == "zincrby"]
        rolling_union = [args for name, args in commands if name == "zunionstore"]
        bucket_key = bucket_updates[0][0]
        self.assertEqual(count, 1)
        self.assertTrue(bucket_key.startswith("wikipulse:edits:minute:"))
        self.assertIn(bucket_key, rolling_union[0][1])
        self.assertEqual(len(rolling_union[0][1]), 15)
        self.assertFalse(any(name == "zremrangebyscore" for name, _ in commands))


class CollectionValidationTests(unittest.TestCase):
    def test_rejects_windows_beyond_eventstreams_demo_retention(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(ValueError, "days must be between"):
                collect_history(directory, days=8)

    def test_rejects_inverted_collection_window(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(ValueError, "earlier than until"):
                collect_history(
                    directory,
                    days=1,
                    since=datetime(2026, 1, 2, tzinfo=timezone.utc),
                    until=datetime(2026, 1, 1, tzinfo=timezone.utc),
                )

    def test_recent_changes_backfill_uses_rowiki_api_and_preserves_rc_id(self):
        class FakeResponse:
            status_code = 200

            def __init__(self, value):
                self.value = value
                self.closed = False

            def raise_for_status(self):
                return None

            def json(self):
                return self.value

            def close(self):
                self.closed = True

        response = FakeResponse(
            {
                "query": {
                    "recentchanges": [
                        {
                            "rcid": 41,
                            "timestamp": "2026-01-02T03:04:05Z",
                            "title": "Pagina de test",
                            "user": "Test",
                            "ns": 0,
                            "oldlen": 10,
                            "newlen": 12,
                            "revid": 99,
                        }
                    ]
                }
            }
        )
        fake_requests = types.SimpleNamespace(
            Session=lambda: types.SimpleNamespace(
                headers={},
                get=lambda url, params, timeout: response,
                close=lambda: None,
            )
        )
        start = datetime(2026, 1, 2, 3, tzinfo=timezone.utc)
        end = datetime(2026, 1, 2, 4, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as directory, patch.dict(sys.modules, {"requests": fake_requests}):
            count = collect_recent_changes(directory, since=start, until=end)
            records = list(read_archive(directory))
        self.assertEqual(count, 1)
        self.assertEqual(records[0].event_id, "41")
        self.assertEqual(records[0].source_id, "rowiki:rc:41")
        self.assertEqual(records[0].event["wiki"], "rowiki")
        self.assertEqual(records[0].event["length"]["new"], 12)
        self.assertEqual(records[0].event["raw_change"]["rcid"], 41)
        self.assertTrue(response.closed)

    def test_rate_limit_retries_same_page_without_rearchiving_previous_page(self):
        import requests

        pages = []
        for status, value in [
            (200, {"continue": {"rccontinue": "next"}, "query": {"recentchanges": [
                {"rcid": 1, "timestamp": "2026-01-02T03:04:05Z", "title": "First"}
            ]}}),
            (429, {}),
            (200, {"query": {"recentchanges": [
                {"rcid": 2, "timestamp": "2026-01-02T03:05:05Z", "title": "Second"}
            ]}}),
        ]:
            response = requests.Response()
            response.raw = Mock()
            response.status_code = status
            response._content = json.dumps(value).encode()
            response.headers["Retry-After"] = "4"
            pages.append(response)
        requested_pages = []

        def fetch(url, params, timeout):
            requested_pages.append(params.get("rccontinue"))
            return pages.pop(0)

        session = Mock()
        session.get.side_effect = fetch
        with tempfile.TemporaryDirectory() as directory, patch(
            "requests.Session", return_value=session
        ), patch("wikipulse.collector.time.sleep") as sleep:
            count = collect_recent_changes(
                directory,
                since=datetime(2026, 1, 2, 3, tzinfo=timezone.utc),
                until=datetime(2026, 1, 2, 4, tzinfo=timezone.utc),
            )
            records = list(read_archive(directory))
        self.assertEqual(count, 2)
        self.assertEqual([record.event_id for record in records], ["1", "2"])
        self.assertEqual(requested_pages, [None, "next", "next"])
        sleep.assert_any_call(4.0)
        session.close.assert_called_once()

    def test_eventstreams_backfill_filters_other_wikis_and_closes_response(self):
        class FakeResponse:
            closed = False

            def raise_for_status(self):
                return None

            def iter_lines(self):
                for event_id, wiki, timestamp in [
                    ("global-1", "enwiki", "2026-01-02T03:10:00Z"),
                    ("rowiki-1", "rowiki", "2026-01-02T03:20:00Z"),
                    ("rowiki-log", "rowiki", "2026-01-02T03:30:00Z"),
                    ("global-2", "enwiki", "2026-01-02T04:10:00Z"),
                ]:
                    yield f"id: {event_id}".encode()
                    yield (
                        "data: "
                        + json.dumps(
                            {
                                "wiki": wiki,
                                "timestamp": timestamp,
                                "type": "log" if event_id == "rowiki-log" else "edit",
                                "title": f"Page {event_id}",
                            }
                        )
                    ).encode()
                    yield b""

            def close(self):
                self.closed = True

        response = FakeResponse()
        requests_stub = types.SimpleNamespace(get=lambda *args, **kwargs: response)
        start = datetime(2026, 1, 2, 3, tzinfo=timezone.utc)
        end = datetime(2026, 1, 2, 4, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as directory, patch.dict(sys.modules, {"requests": requests_stub}):
            count = collect_history(directory, since=start, until=end)
            records = list(read_archive(directory))
        self.assertEqual(count, 1)
        self.assertEqual([record.event_id for record in records], ["rowiki-1"])
        self.assertTrue(response.closed)

    def test_eventstreams_partial_batch_is_archived_before_disconnect_is_reported(self):
        class FakeResponse:
            closed = False

            def raise_for_status(self):
                return None

            def iter_lines(self):
                yield b"id: rowiki-checkpoint"
                yield b'data: {"wiki":"rowiki","timestamp":"2026-01-02T03:20:00Z","title":"Saved"}'
                yield b""
                raise OSError("connection interrupted")

            def close(self):
                self.closed = True

        response = FakeResponse()
        requests_stub = types.SimpleNamespace(get=lambda *args, **kwargs: response)
        start = datetime(2026, 1, 2, 3, tzinfo=timezone.utc)
        end = datetime(2026, 1, 2, 4, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as directory, patch.dict(sys.modules, {"requests": requests_stub}):
            checkpoint = Path(directory) / "state" / "last-id.txt"
            with self.assertRaisesRegex(OSError, "connection interrupted"):
                collect_history(
                    Path(directory) / "archive",
                    since=start,
                    until=end,
                    state_file=checkpoint,
                )
            records = list(read_archive(Path(directory) / "archive"))
            saved_checkpoint = checkpoint.read_text(encoding="utf-8")
        self.assertEqual([record.event_id for record in records], ["rowiki-checkpoint"])
        self.assertEqual(saved_checkpoint, "rowiki-checkpoint")
        self.assertTrue(response.closed)


class StateFileTests(unittest.TestCase):
    def test_state_save_falls_back_when_bind_mount_refuses_rename(self):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory) / "last_event_id.txt"
            state.write_text("old", encoding="utf-8")
            with patch.object(Path, "replace", side_effect=PermissionError("denied")):
                _save_last_event_id(state, "new-id")
            self.assertEqual(state.read_text(encoding="utf-8"), "new-id")
            self.assertFalse(state.with_suffix(".txt.tmp").exists())


if __name__ == "__main__":
    unittest.main()
