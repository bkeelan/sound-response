"""End-to-end check of the Kafka producers against the local Compose broker (docker-compose.yml).

Assumes `docker compose up -d` and `uv run local-topics` have run; starts nothing itself. Runs the real producer
code paths (drill seed, a fast full drill, one hazard-ingest replay, one console-style decision) with `--local`,
then reads every source topic back with a plain consumer and the Avro deserializer. A topic that is empty, or a
record that does not deserialize, fails the run: that is the signal KafkaSink or a schema is broken.
"""

import argparse
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from scripts import local_kafka

ROOT = Path(__file__).resolve().parent.parent
USGS = ROOT / "tests" / "fixtures" / "usgs-all-hour.json"
NWS = ROOT / "tests" / "fixtures" / "nws-alerts-wa.json"
READ_TIMEOUT_S = 15


def produce() -> None:
    from scripts import drill, hazard_ingest
    from scripts.producer import KafkaSink

    # --seed-only covers facilities, crews and shelters; the fast full drill adds the hazard and telemetry topics
    # (the clock multiplier makes 40 simulated minutes take well under a second of wall time).
    if drill.main(["--drill", "--seed-only", "--local"]) != 0:
        raise RuntimeError("drill --seed-only failed")
    if drill.main(["--drill", "--speed", "100000", "--auto-accept", "--local"]) != 0:
        raise RuntimeError("drill failed")
    # A throwaway state file: the default one would dedupe a second run into zero rows.
    with tempfile.TemporaryDirectory() as scratch:
        hazard_ingest.main(
            ["--once", "--local", "--state", str(Path(scratch) / "state.json"), "--replay", str(USGS), str(NWS)]
        )
    sink = KafkaSink(local_kafka.local_credentials())
    now = datetime.now(timezone.utc)
    sink.publish(
        "decisions",
        "smoke>E-1-O1",
        {"decided_at": now, "action": "ACCEPT", "crew_id": "C-01", "facility_id": "F-001", "is_drill": True},
    )
    sink.close()


def read_back(topic: str) -> dict:
    """Every record on partition 0, deserialized. Raises on a record that does not decode."""
    import struct
    import uuid

    from confluent_kafka import Consumer, TopicPartition
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    registry = SchemaRegistryClient({"url": local_kafka.SCHEMA_REGISTRY_URL})
    deserialize = AvroDeserializer(registry)
    consumer = Consumer(
        {
            "bootstrap.servers": local_kafka.BOOTSTRAP_SERVERS,
            "group.id": f"local-smoke-{uuid.uuid4()}",
            "enable.auto.commit": False,
        }
    )
    try:
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
        consumer.assign([TopicPartition(topic, 0, low)])
        result = {"topic": topic, "messages": 0, "tombstones": 0, "key": "", "schema_id": "", "fields": ""}
        position, idle = low, 0.0
        while position < high and idle < READ_TIMEOUT_S:
            msg = consumer.poll(1.0)
            if msg is None:
                idle += 1.0
                continue
            if msg.error():
                raise RuntimeError(f"{topic}: {msg.error()}")
            idle, position = 0.0, msg.offset() + 1
            result["messages"] += 1
            if msg.value() is None:
                result["tombstones"] += 1
                continue
            record = deserialize(msg.value(), SerializationContext(topic, MessageField.VALUE))
            if not result["fields"]:
                result["key"] = msg.key().decode("utf-8")
                result["schema_id"] = struct.unpack(">I", msg.value()[1:5])[0]
                result["fields"] = ",".join(record)
        if position < high:
            raise RuntimeError(f"{topic}: read {position - low} of {high - low} messages before timing out")
        return result
    finally:
        consumer.close()


def check_topics() -> str | None:
    from confluent_kafka.admin import AdminClient

    existing = set(AdminClient({"bootstrap.servers": local_kafka.BOOTSTRAP_SERVERS}).list_topics(timeout=10).topics)
    missing = [t for t in local_kafka.SOURCE_TOPICS if t not in existing]
    return f"missing topics: {', '.join(missing)}. Run: uv run local-topics" if missing else None


def main(argv: list[str] | None = None) -> int:
    argparse.ArgumentParser(prog="local-smoke", description=__doc__.splitlines()[0]).parse_args(argv)
    try:
        problem = check_topics()
    except Exception as error:
        problem = f"cannot reach {local_kafka.BOOTSTRAP_SERVERS} ({error}). Run: docker compose up -d"
    if problem:
        print(problem, file=sys.stderr)
        return 1
    produce()

    failures = []
    rows = []
    for topic in local_kafka.SOURCE_TOPICS:
        try:
            row = read_back(topic)
        except Exception as error:
            failures.append(f"{topic}: {error}")
            continue
        rows.append(row)
        if row["messages"] - row["tombstones"] == 0:
            failures.append(f"{topic}: no records")
    width = max(len(t) for t in local_kafka.SOURCE_TOPICS)
    print(f"{'topic':<{width}}  {'msgs':>6}  {'key sample':<22} {'schema':>6}  first record fields")
    for r in rows:
        print(f"{r['topic']:<{width}}  {r['messages']:>6}  {r['key'][:22]:<22} {r['schema_id']!s:>6}  {r['fields']}")
    for failure in failures:
        print(f"FAIL {failure}", file=sys.stderr)
    print("local smoke: " + ("FAILED" if failures else "ok"))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
