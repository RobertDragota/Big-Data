from __future__ import annotations

import argparse
import sys
from pathlib import Path

from wikipulse.archive import read_archive
from wikipulse.collector import (
    MAX_HISTORY_DAYS,
    collect_with_retry,
    default_archive_path,
    listen_live,
)
from wikipulse.kafka_io import KafkaPublisher
from wikipulse.models import parse_timestamp
from wikipulse.replay import replay_records


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="wikipulse")
    commands = parser.add_subparsers(dest="command", required=True)

    collect = commands.add_parser("collect", help="Archive recent rowiki edit events")
    collect.add_argument("--days", type=int, default=7, choices=range(1, MAX_HISTORY_DAYS + 1))
    collect.add_argument("--since", help="Override the start of the UTC collection window (ISO-8601)")
    collect.add_argument("--until", help="End the collection window at this UTC time (ISO-8601)")
    collect.add_argument("--archive", type=Path, default=default_archive_path())
    collect.add_argument(
        "--source",
        choices=("recentchanges", "eventstreams"),
        default="recentchanges",
        help="Use the site-filtered MediaWiki API for backfills, or EventStreams with client-side wiki filtering",
    )
    collect.add_argument("--wiki", default="rowiki")
    collect.add_argument("--resume", action="store_true", help="Resume the EventStreams source from its saved event ID")
    collect.add_argument("--publish", action="store_true", help="Publish each collected event to Kafka as it is archived")
    collect.add_argument("--bootstrap-servers", default=None)

    listen = commands.add_parser("listen", help="Archive live rowiki edits from EventStreams and publish them to Kafka")
    listen.add_argument("--wiki", default="rowiki")
    listen.add_argument("--archive", type=Path, default=default_archive_path())
    listen.add_argument(
        "--state-file",
        type=Path,
        default=Path("data/state/last_event_id.txt"),
    )
    listen.add_argument("--bootstrap-servers", default=None)

    replay = commands.add_parser("replay", help="Replay archived edits into Kafka")
    replay.add_argument("--archive", type=Path, default=default_archive_path())
    replay.add_argument("--topic", default="wikipulse.recentchange")
    replay.add_argument("--bootstrap-servers", default=None)
    replay.add_argument("--rate-multiplier", type=float, default=60.0)
    replay.add_argument("--max-delay-seconds", type=float, default=2.0)
    replay.add_argument("--limit", type=int, default=None)
    return parser


def _collect(args: argparse.Namespace) -> int:
    publisher = None
    result = 0
    try:
        publisher = KafkaPublisher(args.bootstrap_servers) if args.publish else None
        count = collect_with_retry(
            args.archive,
            days=args.days,
            since=parse_timestamp(args.since) if args.since else None,
            until=parse_timestamp(args.until) if args.until else None,
            resume=args.resume,
            source=args.source,
            wiki=args.wiki,
            on_record=(
                (lambda record: publisher.publish("wikipulse.recentchange", record))
                if publisher
                else None
            ),
        )
    except Exception as error:
        print(f"Collection failed: {error}", file=sys.stderr)
        result = 1
    finally:
        if publisher:
            try:
                publisher.flush()
            except Exception as error:
                print(f"Kafka flush failed: {error}", file=sys.stderr)
                result = 1
    if result:
        return result
    print(f"Archived {count} event(s) to {args.archive}")
    return 0


def _replay(args: argparse.Namespace) -> int:
    if args.limit is not None and args.limit < 1:
        print("--limit must be positive", file=sys.stderr)
        return 2
    publisher = None
    result = 0
    count = 0
    try:
        publisher = KafkaPublisher(args.bootstrap_servers)
        count = replay_records(
            read_archive(args.archive),
            lambda record: publisher.publish(args.topic, record),
            rate_multiplier=args.rate_multiplier,
            max_delay_seconds=args.max_delay_seconds,
            limit=args.limit,
        )
    except Exception as error:
        print(f"Replay failed: {error}", file=sys.stderr)
        result = 1
    finally:
        if publisher:
            try:
                publisher.flush()
            except Exception as error:
                print(f"Kafka flush failed: {error}", file=sys.stderr)
                result = 1
    if result:
        return result
    print(f"Replayed {count} event(s) to topic {args.topic}")
    return 0


def _listen(args: argparse.Namespace) -> int:
    publisher = None
    result = 0
    try:
        publisher = KafkaPublisher(args.bootstrap_servers)
        listen_live(
            args.archive,
            args.state_file,
            wiki=args.wiki,
            on_record=lambda record: publisher.publish("wikipulse.recentchange", record),
        )
    except KeyboardInterrupt:
        print("Live collector stopped")
    except Exception as error:
        print(f"Live collection failed: {error}", file=sys.stderr)
        result = 1
    finally:
        if publisher:
            try:
                publisher.flush()
            except Exception as error:
                print(f"Kafka flush failed: {error}", file=sys.stderr)
                result = 1
    return result


def main(argv: list[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    if args.command == "collect":
        return _collect(args)
    if args.command == "replay":
        return _replay(args)
    if args.command == "listen":
        return _listen(args)
    parser.error(f"unknown command {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
