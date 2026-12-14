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

from scripts.console import LATEST_BY
from scripts.lightning_client import MAX_ROWS, LightningClient, LightningError, TableNotFound, dedupe_latest, select

# Every table the console reads and the column it orders by (console.py `rows()` callers); a table the console adds
# must be added here or the replay shows it empty.
READ_ORDER = {
    **LATEST_BY,
    "hazard_events": "occurred_at",
    "crew_telemetry": "ts",
    "sensor_readings_scored": "ts",
}
# Tables the console shows several rows per key from (a crew's last two positions, a bridge's reading history); every
# other table it collapses to one row per key. Deduping sensor readings would leave one point per bridge, no chart.
TRAIL_TABLES = {"crew_telemetry", "sensor_readings_scored"}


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
        try:
            rows = lightning.query(select(table, (), (column, "DESC"), MAX_ROWS))
        except TableNotFound:
            found[table] = None
            continue
        found[table] = rows if table in TRAIL_TABLES else dedupe_latest(rows, "key", column)
    return found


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
