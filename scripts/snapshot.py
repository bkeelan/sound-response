"""Save the deployed Lightning Tables as JSONL so `uv run console --fake DIR` replays them offline.

Run:
    uv run snapshot tmp/snap-t3m30          # during a cloud drill; then: uv run console --fake tmp/snap-t3m30

Each table is read with the exact query the console sends, so the fake serves the same rows the live console
showed. It reads with the Global API key in credentials.env and the deployment's ids from terraform/core state
(prompted for when there is none), as `uv run console` does; nothing is written to Kafka.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from scripts.console import LATEST_BY, read_sensor_rows
from scripts.lightning_client import MAX_ROWS, LightningClient, LightningError, TableNotFound, dedupe_latest, select

# Every table the console reads and the column it orders by (console.py `rows()` callers); a table the console adds
# must be added here or the replay shows it empty.
READ_ORDER = {
    **LATEST_BY,
    "hazard_events": "occurred_at",
    "crew_telemetry": "ts",
    "sensor_readings_scored": "ts",
}
# Read per bridge, not with one table-wide query: the 200-row cap is shared by every sensor, which left each bridge
# a few dozen readings, so the spike aged out of a replay's chart. Each bridge with a SENSOR hazard gets the readings
# `/api/sensors` reads for it (its newest run, paged by ts).
SENSOR_TABLE = "sensor_readings_scored"
# Tables the console shows several rows per key from (a crew's last two positions); every
# other table it collapses to one row per key. Sensor readings keep their history too, via capture_sensor_readings.
TRAIL_TABLES = {"crew_telemetry"}


def live_lightning() -> LightningClient:
    """The deployed Lightning Tables, read with the Global API key saved in credentials.env (no Kafka credentials)."""
    from scripts import setup_rtce as rtce

    creds_file = rtce._find_credentials_file()
    creds = rtce._load_env_file(creds_file)
    key, secret = creds.get(rtce._CRED_KEY, ""), creds.get(rtce._CRED_SECRET, "")
    if not key or not secret:
        sys.exit(
            f"No Global API key in credentials.env ({rtce._CRED_KEY}). Run `uv run deploy` or `uv run setup-rtce`."
        )
    infra = rtce._get_infra(creds_file)
    host = f"https://sql.{infra['region']}.{infra.get('cloud', 'aws').lower() or 'aws'}.confluent.cloud"
    return LightningClient(host, key, secret, infra["env_id"], infra["cluster_id"])


def capture(lightning) -> dict[str, list[dict] | None]:
    """Rows per table, newest first; None for a table with no Lightning Table yet (dispatches before the agents).

    Each key keeps only the row the console's own `dedupe_latest` picks from the same rows, so a replay holds one
    candidate per key and shows the live winner whatever tie rule the fake applies.
    """
    found: dict[str, list[dict] | None] = {}
    for table, column in READ_ORDER.items():
        if table == SENSOR_TABLE:
            continue  # after the loop: which bridges to read comes from hazard_events
        try:
            rows = lightning.query(select(table, (), (column, "DESC"), MAX_ROWS))
        except TableNotFound:
            found[table] = None
            continue
        found[table] = rows if table in TRAIL_TABLES else dedupe_latest(rows, "key", column)
    found[SENSOR_TABLE] = capture_sensor_readings(lightning, found.get("hazard_events") or [])
    return found


def capture_sensor_readings(lightning, hazards: list[dict]) -> list[dict] | None:
    """Newest first, like the other trail tables; None when the table does not exist yet."""
    bridges = sorted({h["facility_id"] for h in hazards if h.get("kind") == "SENSOR" and h.get("facility_id")})

    def read(where):
        return lightning.query(select(SENSOR_TABLE, where, ("ts", "DESC"), MAX_ROWS))

    rows: list[dict] = []
    try:
        for facility_id in bridges:
            rows.extend(read_sensor_rows(read, facility_id))
    except TableNotFound:
        return None
    return sorted(rows, key=lambda r: str(r.get("ts")), reverse=True)


def write(directory: Path, found: dict[str, list[dict] | None]) -> None:
    """Writes every file beside its target first and swaps them in only once all are written, so a failure leaves
    the previous capture whole rather than mixing two moments of the drill."""
    directory.mkdir(parents=True, exist_ok=True)
    staged = []
    for table, rows in found.items():
        if rows is None:
            continue
        path = directory / f"{table}.jsonl"
        temp = path.with_name(path.name + ".tmp")
        with temp.open("w", encoding="utf-8", newline="\n") as handle:
            # Oldest first, like an appended topic. Rows of different keys that tie on the order column replay in
            # live order only if FakeLightning lists the later line first on a DESC tie; which row each key shows
            # does not depend on that, since capture() keeps one per key.
            for row in reversed(rows):
                value = {k: v for k, v in row.items() if k != "key"}
                handle.write(json.dumps({"key": row.get("key"), "value": value}, default=str) + "\n")
        staged.append((temp, path))
    for temp, path in staged:
        temp.replace(path)
    for table, rows in found.items():
        if rows is None:
            # A file left from an earlier capture would bring back a table that did not exist at this one.
            (directory / f"{table}.jsonl").unlink(missing_ok=True)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="snapshot", description="Save the Lightning Tables for `console --fake DIR`.")
    p.add_argument("directory", metavar="DIR", help="where to write one <table>.jsonl per served table")
    args = p.parse_args(argv)
    directory = Path(args.directory)
    try:
        found = capture(live_lightning())
    except LightningError as exc:
        print(f"Snapshot not written: {exc}", file=sys.stderr)
        return 1
    write(directory, found)
    for table, rows in found.items():
        print(f"  {table:<18} {'no Lightning Table yet' if rows is None else f'{len(rows)} rows'}")
    print(f"Saved to {directory}. View it with: uv run console --fake {directory}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
