"""The one place that knows how to reach the local Docker Compose broker (docker-compose.yml).

`uv run drill`, `uv run hazard-ingest` and the console's decisions writer all take `--local` (or
`SOUND_RESPONSE_LOCAL=1`) and call `resolve_credentials`; none of them repeat the broker settings.

Local mode exists to catch serialization, key-format and schema-registration bugs without spending Confluent Cloud
credit. It differs from the cloud path in two deliberate ways, which the KafkaSinks read from `producer_config` and
`serializer_conf`:
- No SASL/TLS and no Schema Registry auth: the Compose services are PLAINTEXT and open, bound to localhost.
- Schemas are auto-registered from the inline ones. In the cloud the Flink DDL owns the subject and a producer must
  never register a competing one; locally nothing else registers, and the inline schema must win (a stale registered
  one would hide drift in SCHEMAS).
"""

import argparse
import os
import sys

BOOTSTRAP_SERVERS = "localhost:9092"
SCHEMA_REGISTRY_URL = "http://localhost:8081"
ENV_VAR = "SOUND_RESPONSE_LOCAL"

# The source topics from docs/data-model.md. Derived topics are Flink's and never exist locally. One partition each:
# the producers pin partition 0 (the cloud topics are single-partition too).
SOURCE_TOPICS = (
    "hazard_raw",
    "hazard_events",
    "facilities",
    "crews",
    "crew_telemetry",
    "shelter_inventory",
    "structure_telemetry",
    "decisions",
)


def enabled(flag: bool = False) -> bool:
    return bool(flag) or os.environ.get(ENV_VAR, "").strip().lower() in ("1", "true", "yes")


def local_credentials() -> dict[str, str]:
    return {"local": "1", "bootstrap_servers": BOOTSTRAP_SERVERS, "schema_registry_url": SCHEMA_REGISTRY_URL}


def resolve_credentials(local: bool = False) -> dict[str, str]:
    """Local broker settings when `--local`/SOUND_RESPONSE_LOCAL is on, otherwise the Confluent Cloud ones."""
    if enabled(local):
        return local_credentials()
    from scripts.terraform import extract_kafka_credentials, get_project_root

    return extract_kafka_credentials("terraform", get_project_root())


def is_local(credentials: dict) -> bool:
    return bool(credentials.get("local"))


def registry_config(credentials: dict) -> dict[str, str]:
    config = {"url": credentials["schema_registry_url"]}
    if not is_local(credentials):
        config["basic.auth.user.info"] = (
            f"{credentials['schema_registry_api_key']}:{credentials['schema_registry_api_secret']}"
        )
    return config


def producer_config(credentials: dict, client_id: str = "") -> dict:
    config: dict = {"bootstrap.servers": credentials["bootstrap_servers"], "linger.ms": 20}
    # Stream Lineage labels a producer node by its client ID; without one every producer is "rdkafka" and the
    # simulated drill and the real hazard feeds merge into one node.
    if client_id:
        config["client.id"] = client_id
    if not is_local(credentials):
        config.update(
            {
                "security.protocol": "SASL_SSL",
                "sasl.mechanism": "PLAIN",
                "sasl.username": credentials["kafka_api_key"],
                "sasl.password": credentials["kafka_api_secret"],
            }
        )
    return config


def serializer_conf(credentials: dict) -> dict[str, bool]:
    if is_local(credentials):
        return {"auto.register.schemas": True}
    return {"auto.register.schemas": False, "use.latest.version": True}


def add_local_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--local",
        action="store_true",
        help=f"produce to the Docker Compose broker on {BOOTSTRAP_SERVERS} instead of Confluent Cloud "
        f"(or set {ENV_VAR}=1)",
    )


def create_topics(bootstrap_servers: str = BOOTSTRAP_SERVERS) -> list[str]:
    """Create the missing source topics (1 partition, replication 1). Returns the names it created."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    existing = set(admin.list_topics(timeout=10).topics)
    wanted = [t for t in SOURCE_TOPICS if t not in existing]
    created = []
    for topic, future in admin.create_topics(
        [NewTopic(t, num_partitions=1, replication_factor=1) for t in wanted]
    ).items():
        future.result()
        created.append(topic)
    return created


def topics_main(argv: list[str] | None = None) -> int:
    argparse.ArgumentParser(
        prog="local-topics", description="Create the source topics on the local Docker Compose broker."
    ).parse_args(argv)
    try:
        created = create_topics()
    except Exception as error:
        print(f"Could not reach {BOOTSTRAP_SERVERS}: {error}\nStart it with: docker compose up -d", file=sys.stderr)
        return 1
    print(f"Created {len(created)} topic(s): {', '.join(created) or 'none, all already exist'}")
    return 0


if __name__ == "__main__":
    sys.exit(topics_main())
