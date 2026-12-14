"""Where drill records go: Kafka with Avro via Schema Registry, or JSONL files for --dry-run and tests.

The two sinks share `publish(topic, key, value)` so the scenario code never knows which one it feeds.
Schemas are inline so the dry run validates every record against the same column names and types as
docs/data-model.md without a Confluent Cloud connection.
"""

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from scripts import local_kafka

TS = {"type": "long", "logicalType": "timestamp-millis"}


def _field(name: str, avro_type, nullable: bool = True) -> dict:
    return {
        "name": name,
        "type": ["null", avro_type] if nullable else avro_type,
        **({"default": None} if nullable else {}),
    }


def _schema(topic: str, *fields: dict) -> dict:
    return {"type": "record", "name": topic, "namespace": "soundresponse", "fields": list(fields)}


# The Kafka message key (facility_id, event_id, ...) is not a value field here: the Flink tables declare it as the
# `key` column with 'key.format' = 'raw'. KafkaSink adds it when the registered value schema has a `key` field.
SCHEMAS = {
    "hazard_events": _schema(
        "hazard_events",
        _field("occurred_at", TS),
        _field("kind", "string"),
        _field("source", "string", False),
        _field("is_drill", "boolean", False),
        _field("lat", "double"),
        _field("lon", "double"),
        _field("magnitude", "double"),
        _field("depth_km", "double"),
        _field("severity", "string"),
        _field("nws_zones", {"type": "array", "items": "string"}),
        _field("headline", "string"),
        _field("expires_at", TS),
        _field("facility_id", "string"),
    ),
    "facilities": _schema(
        "facilities",
        _field("name", "string"),
        _field("type", "string"),
        _field("lat", "double"),
        _field("lon", "double"),
        _field("nws_zone", "string"),
        _field("county", "string"),
        _field("criticality", "int"),
        _field("occupancy", "int"),
        _field("is_fictional", "boolean"),
        _field("as_of", TS),
    ),
    "crews": _schema(
        "crews",
        _field("type", "string"),
        _field("status", "string"),
        _field("lat", "double"),
        _field("lon", "double"),
        _field("home_base", "string"),
        _field("assigned_facility_id", "string"),
        _field("as_of", TS),
    ),
    "crew_telemetry": _schema(
        "crew_telemetry",
        _field("ts", TS),
        _field("lat", "double"),
        _field("lon", "double"),
        _field("speed_kph", "double"),
        _field("heading", "double"),
    ),
    "shelter_inventory": _schema(
        "shelter_inventory",
        _field("name", "string"),
        _field("lat", "double"),
        _field("lon", "double"),
        _field("capacity", "int"),
        _field("available_spaces", "int"),
        _field("as_of", TS),
    ),
    "structure_telemetry": _schema(
        "structure_telemetry",
        _field("ts", TS),
        _field("accel_g", "double"),
        _field("tilt_mrad", "double"),
        _field("source", "string", False),
        _field("is_drill", "boolean", False),
        _field("run_id", "string", False),
    ),
    # Written by the console (POST /api/decisions), not the drill; kept here so every producer shares one schema source.
    "decisions": _schema(
        "decisions",
        _field("decided_at", TS),
        _field("action", "string"),
        _field("crew_id", "string"),
        _field("facility_id", "string"),
        _field("is_drill", "boolean", nullable=False),
    ),
}


def _json_default(value):
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{value.microsecond // 1000:03d}Z"
    raise TypeError(f"not JSON serializable: {type(value)}")


class JsonlSink:
    """One `<topic>.jsonl` per topic in `directory`; every value is checked against the topic's Avro schema."""

    def __init__(self, directory: Path, suffix: str = ""):
        import fastavro

        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.suffix = suffix
        self.files = {}
        self.parsed = {topic: fastavro.parse_schema(schema) for topic, schema in SCHEMAS.items()}
        self.validate = fastavro.validation.validate

    def publish(self, topic: str, key: str, value: dict | None) -> None:
        if value is not None:
            self.validate(value, self.parsed[topic], raise_errors=True)
        if topic not in self.files:
            path = self.directory / f"{topic}{self.suffix}.jsonl"
            self.files[topic] = path.open("w", encoding="utf-8", newline="\n")
        self.files[topic].write(json.dumps({"key": key, "value": value}, default=_json_default) + "\n")

    def flush(self) -> None:
        for handle in self.files.values():
            handle.flush()

    def close(self) -> None:
        for handle in self.files.values():
            handle.close()
        self.files = {}


class KafkaSink:
    """Produces Avro records the way the quickstart's generator does (SASL_SSL, Schema Registry basic auth).

    With local credentials (scripts/local_kafka.py) it talks PLAINTEXT to the Compose broker instead.

    The registered value schema (created by the Flink DDL) wins over the inline one when it exists, and the record
    is cut down to its fields: whether Flink puts the raw key column into the value schema is the one thing the
    inline schemas cannot know.
    """

    def __init__(self, credentials: dict):
        from confluent_kafka import Producer
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.serialization import StringSerializer

        self.credentials = credentials
        self.schema_registry = SchemaRegistryClient(local_kafka.registry_config(credentials))
        self.producer = Producer(local_kafka.producer_config(credentials, client_id="sound-response-drill-simulated"))
        self.string = StringSerializer("utf_8")
        self.serializers = {}

    def _serializer(self, topic: str):
        if topic not in self.serializers:
            from confluent_kafka.schema_registry.avro import AvroSerializer
            from confluent_kafka.schema_registry.error import SchemaRegistryError

            if local_kafka.is_local(self.credentials):
                schema_str = json.dumps(SCHEMAS[topic])  # the inline schema is the thing under test
            else:
                try:
                    schema_str = self.schema_registry.get_latest_version(f"{topic}-value").schema.schema_str
                except SchemaRegistryError as exc:
                    if exc.http_status_code != 404:
                        raise
                    logging.warning("No registered schema for %s; using the inline one", topic)
                    schema_str = json.dumps(SCHEMAS[topic])
            fields = [f["name"] for f in json.loads(schema_str)["fields"]]
            serializer = AvroSerializer(
                self.schema_registry, schema_str, conf=local_kafka.serializer_conf(self.credentials)
            )
            self.serializers[topic] = (serializer, fields)
        return self.serializers[topic]

    def publish(self, topic: str, key: str, value: dict | None) -> None:
        from confluent_kafka.serialization import MessageField, SerializationContext

        payload = None
        if value is not None:
            serializer, fields = self._serializer(topic)
            row = {"key": key, **value}
            row = {name: row.get(name) for name in fields}
            payload = serializer(row, SerializationContext(topic, MessageField.VALUE))
        encoded_key = self.string(key, SerializationContext(topic, MessageField.KEY))
        while True:
            try:
                self.producer.produce(topic, key=encoded_key, value=payload, partition=0)
                break
            except BufferError:
                self.producer.poll(1)
        self.producer.poll(0)

    def flush(self) -> None:
        pending = self.producer.flush(60)
        if pending:
            raise RuntimeError(f"{pending} records were not delivered")

    def close(self) -> None:
        self.flush()
