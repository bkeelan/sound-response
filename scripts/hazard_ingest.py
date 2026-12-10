"""Poll the public USGS and NWS hazard feeds and append their features to the `hazard_raw` topic.

Run `uv run hazard-ingest` (see the README, "Real hazard feeds"). Contract: docs/data-model.md.

Design constraints:
- Flink never retracts a row that ages out, so this poller emits an explicit expiry row when an id leaves the feed.
- Expiry is only judged after a *successful* fetch. A failed poll proves nothing about the feed, and treating it as
  "empty" would expire every hazard at once.
- All network and Kafka access sits behind `Fetcher` and `Sink` so tests and `--dry-run` never touch either.
"""

import argparse
import json
import logging
import os
import time
from collections.abc import Callable, Iterable
from datetime import datetime, timezone
from pathlib import Path
from typing import Protocol

TOPIC = "hazard_raw"
MIN_INTERVAL = 30  # Seconds. USGS and NWS ask for polite polling; the demo needs one poll a minute at most.
DEFAULT_INTERVAL = 60
USER_AGENT = "sound-response-demo (contact: see repo)"
USGS_URL = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson"
NWS_URL = "https://api.weather.gov/alerts/active?area=WA"
SOURCES = {"USGS": USGS_URL, "NWS": NWS_URL}
DEFAULT_STATE = Path("tmp") / "hazard_ingest.state.json"

HAZARD_RAW_SCHEMA = json.dumps(
    {
        "type": "record",
        "name": "hazard_raw_value",
        "namespace": "soundresponse",
        "fields": [
            {"name": "payload", "type": "string"},
            {"name": "source", "type": "string"},
            {"name": "fetched_at", "type": {"type": "long", "logicalType": "timestamp-millis"}},
        ],
    }
)

logger = logging.getLogger(__name__)


class FetchError(Exception):
    """A feed could not be read after every retry."""


class Fetcher(Protocol):
    def fetch(self, source: str) -> dict:
        """Return the parsed GeoJSON FeatureCollection for "USGS" or "NWS"; raise FetchError on failure."""


class Sink(Protocol):
    """Where rows go. Kept this small so the shared producer adapter can replace it unchanged."""

    def write(self, topic: str, key: str, value: dict) -> None: ...

    def flush(self) -> None: ...


class HttpFetcher:
    ATTEMPTS = 3
    TIMEOUT = (5, 20)  # connect, read

    def __init__(self, sleep: Callable[[float], None] = time.sleep):
        self.sleep = sleep

    def fetch(self, source: str) -> dict:
        import requests

        # NWS rejects requests without a User-Agent; geo+json is the media type it documents for alerts.
        headers = {"User-Agent": USER_AGENT, "Accept": "application/geo+json"}
        problem = ""
        for attempt in range(self.ATTEMPTS):
            try:
                response = requests.get(SOURCES[source], headers=headers, timeout=self.TIMEOUT)
                if response.status_code < 400:
                    return response.json()
                problem = f"HTTP {response.status_code}"
                if response.status_code < 500 and response.status_code != 429:
                    break  # a client error will not fix itself on retry
            except (requests.RequestException, ValueError) as error:
                problem = str(error)
            if attempt < self.ATTEMPTS - 1:
                self.sleep(2**attempt)
        raise FetchError(f"{source}: {problem}")


class ReplayFetcher:
    """Serves saved GeoJSON files instead of HTTP. Each file is the feed of whichever source it looks like."""

    def __init__(self, files: Iterable[Path | str]):
        self.docs: dict[str, dict] = {}
        for name in files:
            doc = json.loads(Path(name).read_text(encoding="utf-8"))
            # Only USGS collections carry a `metadata` block; NWS ones carry `@context` and `title`.
            self.docs["USGS" if "metadata" in doc else "NWS"] = doc

    def fetch(self, source: str) -> dict:
        if source not in self.docs:
            raise FetchError(f"{source}: no replay file")
        return self.docs[source]


class JsonlSink:
    """One `<topic>.jsonl` file per topic in a directory; used by --dry-run."""

    def __init__(self, directory: Path | str):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)

    def write(self, topic: str, key: str, value: dict) -> None:
        with open(self.directory / f"{topic}.jsonl", "a", encoding="utf-8", newline="\n") as handle:
            handle.write(json.dumps({"topic": topic, "key": key, "value": value}) + "\n")

    def flush(self) -> None:
        pass


class KafkaSink:
    """Produces `hazard_raw` to Confluent Cloud: raw string key, Avro value through Schema Registry."""

    def __init__(self, credentials: dict[str, str]):
        from confluent_kafka import Producer
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.avro import AvroSerializer
        from confluent_kafka.serialization import StringSerializer

        registry = SchemaRegistryClient(
            {
                "url": credentials["schema_registry_url"],
                "basic.auth.user.info": (
                    f"{credentials['schema_registry_api_key']}:{credentials['schema_registry_api_secret']}"
                ),
            }
        )
        self.producer = Producer(
            {
                "bootstrap.servers": credentials["bootstrap_servers"],
                "security.protocol": "SASL_SSL",
                "sasl.mechanism": "PLAIN",
                "sasl.username": credentials["kafka_api_key"],
                "sasl.password": credentials["kafka_api_secret"],
                "linger.ms": 20,
            }
        )
        # The topic's Flink table owns the registered schema; never register a competing one from here.
        self.serializer = AvroSerializer(
            registry, HAZARD_RAW_SCHEMA, conf={"auto.register.schemas": False, "use.latest.version": True}
        )
        self.key_serializer = StringSerializer("utf_8")

    def write(self, topic: str, key: str, value: dict) -> None:
        from confluent_kafka.serialization import MessageField, SerializationContext

        row = dict(value, fetched_at=datetime.fromtimestamp(value["fetched_at"] / 1000, tz=timezone.utc))
        encoded = self.serializer(row, SerializationContext(topic, MessageField.VALUE))
        while True:
            try:
                self.producer.produce(topic, key=self.key_serializer(key), value=encoded)
                break
            except BufferError:
                self.producer.poll(1)
        self.producer.poll(0)

    def flush(self) -> None:
        if self.producer.flush(30):
            raise RuntimeError("Kafka did not acknowledge every hazard_raw row within 30 seconds")


class Poller:
    """Turns successive feed snapshots into `hazard_raw` rows.

    `seen` maps source -> {feature id: version}. The version is USGS's `properties.updated`; NWS ids are already
    versioned (an amended alert gets a new id), so its version is always None.
    """

    def __init__(
        self,
        fetcher: Fetcher,
        sink: Sink,
        state_path: Path | str | None = None,
        clock: Callable[[], float] = time.time,
    ):
        self.fetcher = fetcher
        self.sink = sink
        self.state_path = Path(state_path) if state_path else None
        self.clock = clock
        self.seen: dict[str, dict[str, object]] = {source: {} for source in SOURCES}
        self._load()

    def _load(self) -> None:
        if not self.state_path or not self.state_path.exists():
            return
        try:
            saved = json.loads(self.state_path.read_text(encoding="utf-8"))
            for source in SOURCES:
                self.seen[source] = dict(saved.get(source, {}))
        except (OSError, ValueError, AttributeError):
            logger.warning("Ignoring unreadable state file %s; starting fresh", self.state_path)

    def _save(self) -> None:
        if not self.state_path:
            return
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        scratch = self.state_path.with_name(self.state_path.name + ".part")
        scratch.write_text(json.dumps(self.seen, indent=1, sort_keys=True), encoding="utf-8", newline="\n")
        os.replace(scratch, self.state_path)  # atomic on POSIX and Windows; a crash never leaves half a file

    def _row(self, source: str, payload: str, fetched_at: int) -> dict:
        return {"payload": payload, "source": source, "fetched_at": fetched_at}

    def poll_source(self, source: str, collection: dict) -> int:
        """Emit new, changed, and expired rows for one snapshot of a feed. Returns the number of rows written."""
        fetched_at = int(self.clock() * 1000)
        features = collection.get("features") or []
        seen = self.seen[source]
        current: dict[str, object] = {}
        written = 0
        for feature in features:
            event_id = feature["id"]
            version = (feature.get("properties") or {}).get("updated") if source == "USGS" else None
            if event_id in current:
                continue  # duplicate within one snapshot
            current[event_id] = version
            if event_id in seen and seen[event_id] == version:
                continue
            self.sink.write(TOPIC, event_id, self._row(source, json.dumps(feature), fetched_at))
            written += 1
        for event_id in seen:
            if event_id not in current:
                expiry = json.dumps({"id": event_id, "type": "expiry"})
                self.sink.write(TOPIC, event_id, self._row(source, expiry, fetched_at))
                written += 1
        # State is saved only after the sink flushes, so a crash re-emits (harmless: append + keyed) rather than loses.
        self.sink.flush()
        self.seen[source] = current
        self._save()
        return written

    def poll_once(self) -> int:
        """Poll every source; a source that fails is logged and skipped so the other still runs."""
        total = 0
        for source in SOURCES:
            try:
                collection = self.fetcher.fetch(source)
                total += self.poll_source(source, collection)
            except Exception as error:  # one bad poll must never stop the loop
                logger.warning("Poll of %s failed: %s", source, error)
        return total


def interval_arg(text: str) -> float:
    try:
        value = float(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"{text!r} is not a number") from None
    if value < MIN_INTERVAL:
        raise argparse.ArgumentTypeError(f"--interval must be at least {MIN_INTERVAL} seconds (feed courtesy)")
    return value


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="hazard-ingest", description="Poll USGS and NWS feeds into hazard_raw.")
    parser.add_argument(
        "--interval", type=interval_arg, default=DEFAULT_INTERVAL, help="seconds between polls (min 30)"
    )
    parser.add_argument("--once", action="store_true", help="run one poll cycle and exit")
    parser.add_argument("--dry-run", metavar="DIR", help="write <topic>.jsonl files into DIR instead of producing")
    parser.add_argument(
        "--replay", metavar="FILE", nargs="+", help="read saved GeoJSON files instead of HTTP (one cycle)"
    )
    parser.add_argument(
        "--state", metavar="FILE", help=f"dedupe state file (default {DEFAULT_STATE}; none in --dry-run)"
    )
    parser.add_argument("--clock", metavar="ISO8601", help="pin fetched_at to this UTC instant (deterministic output)")
    return parser.parse_args(argv)


def main(
    argv: list[str] | None = None,
    *,
    fetcher: Fetcher | None = None,
    sink: Sink | None = None,
    clock: Callable[[], float] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """Keyword arguments inject adapters for tests; the CLI passes none."""
    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if clock is None:
        if args.clock:
            pinned = datetime.fromisoformat(args.clock.replace("Z", "+00:00"))
            if pinned.tzinfo is None:
                pinned = pinned.replace(tzinfo=timezone.utc)
            clock = lambda: pinned.timestamp()  # noqa: E731
        else:
            clock = time.time
    if fetcher is None:
        fetcher = ReplayFetcher(args.replay) if args.replay else HttpFetcher()
    if sink is None:
        if args.dry_run:
            sink = JsonlSink(args.dry_run)
        else:
            from .terraform import extract_kafka_credentials, get_project_root

            sink = KafkaSink(extract_kafka_credentials("terraform", get_project_root()))
    # A dry run must not consume dedupe state that a later real run needs.
    state = Path(args.state) if args.state else (None if args.dry_run else DEFAULT_STATE)
    poller = Poller(fetcher, sink, state, clock)
    once = args.once or bool(args.replay)
    try:
        while True:
            written = poller.poll_once()
            logger.info("Poll complete: %d row(s) written", written)
            if once:
                return
            sleep(args.interval)
    except KeyboardInterrupt:
        logger.info("Stopped")


if __name__ == "__main__":
    main()
