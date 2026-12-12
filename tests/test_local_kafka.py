"""The `--local` path: one config resolution shared by every producer, plus the Compose file. No Docker needed."""

import os
from pathlib import Path
from typing import ClassVar

import pytest
import yaml

from scripts import console, drill, hazard_ingest, local_kafka, producer

ROOT = Path(__file__).resolve().parent.parent
LOCAL = {"bootstrap_servers": "localhost:9092", "schema_registry_url": "http://localhost:8081"}


@pytest.fixture(autouse=True)
def _no_local_env(monkeypatch):
    monkeypatch.delenv(local_kafka.ENV_VAR, raising=False)


def assert_local(credentials):
    assert credentials["bootstrap_servers"] == LOCAL["bootstrap_servers"]
    assert credentials["schema_registry_url"] == LOCAL["schema_registry_url"]
    assert local_kafka.is_local(credentials)
    config = local_kafka.producer_config(credentials)
    assert config["bootstrap.servers"] == "localhost:9092"
    assert not any(k.startswith("sasl") or k == "security.protocol" for k in config)
    assert local_kafka.registry_config(credentials) == {"url": "http://localhost:8081"}
    assert local_kafka.serializer_conf(credentials) == {"auto.register.schemas": True}


def test_flag_and_env_both_enable_local(monkeypatch):
    assert not local_kafka.enabled()
    assert local_kafka.enabled(True)
    monkeypatch.setenv(local_kafka.ENV_VAR, "1")
    assert local_kafka.enabled()
    assert_local(local_kafka.resolve_credentials())


def test_resolve_local():
    assert_local(local_kafka.resolve_credentials(True))


def test_cloud_config_is_unchanged():
    cloud = {
        "bootstrap_servers": "pkc.example:9092",
        "kafka_api_key": "k",
        "kafka_api_secret": "s",
        "schema_registry_url": "https://psrc.example",
        "schema_registry_api_key": "rk",
        "schema_registry_api_secret": "rs",
    }
    assert local_kafka.producer_config(cloud)["security.protocol"] == "SASL_SSL"
    assert "client.id" not in local_kafka.producer_config(cloud)
    assert local_kafka.producer_config(cloud, client_id="sound-response-drill-simulated")["client.id"] == (
        "sound-response-drill-simulated"
    )
    assert local_kafka.registry_config(cloud)["basic.auth.user.info"] == "rk:rs"
    assert local_kafka.serializer_conf(cloud) == {"auto.register.schemas": False, "use.latest.version": True}


class Recorder:
    """Stands in for a KafkaSink: remembers the credentials it was built with and accepts any publish."""

    built: ClassVar[list] = []

    def __init__(self, credentials):
        Recorder.built.append(credentials)

    def publish(self, *args):
        pass

    write = publish

    def flush(self):
        pass

    def close(self):
        pass


@pytest.fixture
def recorder():
    Recorder.built = []
    return Recorder


def test_drill_uses_local(recorder, monkeypatch, tmp_path):
    monkeypatch.setattr(producer, "KafkaSink", recorder)
    monkeypatch.setattr(drill, "state_dir", lambda _dry: tmp_path)
    assert drill.main(["--drill", "--seed-only", "--local"]) == 0
    assert_local(recorder.built[0])


def test_hazard_ingest_uses_local(recorder, monkeypatch, tmp_path):
    monkeypatch.setattr(hazard_ingest, "KafkaSink", recorder)
    fixtures = ROOT / "tests" / "fixtures"
    hazard_ingest.main(
        ["--once", "--local", "--state", str(tmp_path / "s.json"), "--replay", str(fixtures / "usgs-all-hour.json")]
    )
    assert_local(recorder.built[0])


def test_console_decisions_writer_uses_local(recorder, monkeypatch, tmp_path):
    import uvicorn

    monkeypatch.setattr(producer, "KafkaSink", recorder)
    monkeypatch.setattr(uvicorn, "run", lambda *a, **k: None)
    assert console.main(["--fake", str(tmp_path), "--local", "--port", "8765"]) == 0
    assert_local(recorder.built[0])


@pytest.mark.parametrize("sink_class", [producer.KafkaSink, hazard_ingest.KafkaSink])
def test_sinks_build_a_plaintext_producer(sink_class, monkeypatch):
    import confluent_kafka

    seen = {}
    monkeypatch.setattr(confluent_kafka, "Producer", lambda conf: seen.setdefault("producer", conf))
    sink_class(local_kafka.local_credentials())
    assert seen["producer"]["bootstrap.servers"] == "localhost:9092"
    assert "security.protocol" not in seen["producer"]


def test_local_serializes_inline_schemas_through_a_mock_registry(monkeypatch):
    """Every topic's inline schema registers and encodes; catches schema and record-shape drift without a broker."""
    import confluent_kafka

    sent = []

    class FakeProducer:
        def __init__(self, conf):
            pass

        def produce(self, topic, key, value, partition):
            sent.append((topic, key, value))

        def poll(self, _t):
            pass

    from confluent_kafka import schema_registry
    from confluent_kafka.schema_registry._sync.mock_schema_registry_client import MockSchemaRegistryClient

    monkeypatch.setattr(confluent_kafka, "Producer", FakeProducer)
    monkeypatch.setattr(schema_registry, "SchemaRegistryClient", MockSchemaRegistryClient)
    sink = producer.KafkaSink(local_kafka.local_credentials())
    start = drill.parse_utc("2026-01-15T18:00:00Z")
    events = drill.build_events(start, 42, 40, True, True, drill.load_facilities())
    events.append(
        (
            start,
            "decisions",
            "d>1",
            {"decided_at": start, "action": "ACCEPT", "crew_id": "C-01", "facility_id": "F-001", "is_drill": True},
        )
    )
    for _, topic, key, value in events:
        sink.publish(topic, key, value)
    assert {t for t, _, _ in sent} == set(local_kafka.SOURCE_TOPICS) - {"hazard_raw"}
    assert all(v[0] == 0 for _, _, v in sent)  # Confluent wire format magic byte
    assert sent[0][1] == events[0][2].encode("utf-8")  # raw string key, not Avro


def test_hazard_raw_serializes_through_a_mock_registry(monkeypatch):
    import confluent_kafka
    from confluent_kafka import schema_registry
    from confluent_kafka.schema_registry._sync.mock_schema_registry_client import MockSchemaRegistryClient

    sent = []

    class FakeProducer:
        def __init__(self, conf):
            pass

        def produce(self, topic, key, value):
            sent.append((topic, key, value))

        def poll(self, _t):
            pass

    monkeypatch.setattr(confluent_kafka, "Producer", FakeProducer)
    monkeypatch.setattr(schema_registry, "SchemaRegistryClient", MockSchemaRegistryClient)
    sink = hazard_ingest.KafkaSink(local_kafka.local_credentials())
    sink.write("hazard_raw", "us1", {"payload": "{}", "source": "USGS", "fetched_at": 1_700_000_000_000})
    assert sent[0][1] == b"us1" and sent[0][2][0] == 0


def test_source_topics_match_the_data_model():
    model = (ROOT / "docs" / "data-model.md").read_text(encoding="utf-8")
    section = model.split("## Source topics")[1].split("## Derived tables")[0]
    documented = {line.split("`")[1] for line in section.splitlines() if line.startswith("| `")}
    assert documented == set(local_kafka.SOURCE_TOPICS)


def test_compose_file():
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose["services"]
    assert set(services) == {"kafka", "schema-registry"}
    for service in services.values():
        _, _, tag = service["image"].partition(":")
        assert tag and tag != "latest" and not tag.startswith("latest"), service["image"]
        assert service["healthcheck"]["test"]
    assert services["kafka"]["image"].startswith("docker.io/apache/kafka:")
    assert services["schema-registry"]["image"].startswith("docker.io/confluentinc/cp-schema-registry:")
    assert "9092:9092" in services["kafka"]["ports"]
    assert "8081:8081" in services["schema-registry"]["ports"]
    # Named volumes only: a bind mount would put broker data in the repo.
    for service in services.values():
        for volume in service.get("volumes", []):
            assert not volume.startswith((".", "/")), volume


@pytest.mark.skipif(not os.environ.get("SOUND_RESPONSE_LOCAL_KAFKA"), reason="needs docker compose up -d")
def test_smoke_against_local_broker():
    from scripts import local_smoke

    assert local_smoke.main([]) == 0
