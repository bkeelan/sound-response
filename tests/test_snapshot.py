"""uv run snapshot: a snapshot served by FakeLightning must answer the console exactly as its source did."""

import json
import re
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from scripts import console, drill, snapshot
from scripts.console import FakeSink, create_app
from scripts.lightning_client import CachedLightning, FakeLightning, LightningError, TableNotFound

ENDPOINTS = ("state", "zones", "hazards", "drill", "crews", "shelters", "dispatches")


@pytest.fixture(scope="module")
def source(tmp_path_factory):
    """A drill dry run plus a HIGH facility_state version, standing in for the live tables."""
    out = tmp_path_factory.mktemp("source")
    args = ["--drill", "--dry-run", str(out), "--speed", "1000", "--seed", "42", "--now", "2026-01-15T18:00:00Z"]
    assert drill.main([*args, "--duration-min", "5"]) == 0
    row = {"name": "Alder Depot", "risk": "HIGH", "updated_at": "2026-01-15T18:03:00.000Z", "is_drill": True}
    (out / "facility_state.jsonl").write_text(json.dumps({"key": "F-001", "value": row}) + "\n", encoding="utf-8")
    return out


def answers(directory):
    """Each endpoint's rows as a sorted list. Rows of different keys that tie on the order column (every crew's first
    `as_of`) replay in live order only if FakeLightning lists the later line first on a DESC tie, so this compares
    contents; test_tie_winner_matches_the_live_console covers which row a key shows."""
    client = TestClient(create_app(CachedLightning(FakeLightning(directory), ttl=0), FakeSink(directory)))
    found = {e: client.get(f"/api/{e}").json() for e in ENDPOINTS}
    return {e: sorted(json.dumps(r, sort_keys=True) for r in v) if isinstance(v, list) else v for e, v in found.items()}


def test_replayed_snapshot_answers_like_its_source(source, tmp_path):
    snapshot.write(tmp_path, snapshot.capture(FakeLightning(source)))
    assert answers(tmp_path) == answers(source)
    assert json.loads(answers(tmp_path)["state"][0])["risk"] == "HIGH"
    assert not list(tmp_path.glob("*.tmp"))


class Live:
    """Answers each table with fixed rows in the order Lightning returned them (ORDER BY ... DESC)."""

    def __init__(self, tables):
        self.tables = tables

    def query(self, sql, max_rows=200):
        table = re.search(r"FROM `(\w+)`", sql)[1]
        if table not in self.tables:
            raise TableNotFound(table)
        return self.tables[table]


def test_tie_winner_matches_the_live_console(tmp_path):
    # Two versions of one facility with the same updated_at, as the v1alpha1 fallback can return them.
    base = {"facility_id": "F-001", "updated_at": "2026-01-15T18:03:00.000Z", "is_drill": True, "source": "SIMULATED"}
    live = Live({"facility_state": [{"key": "F-001", **base, "risk": "HIGH"}, {"key": "F-001", **base, "risk": "OK"}]})
    snapshot.write(tmp_path, snapshot.capture(live))

    def state(backend):
        return TestClient(create_app(CachedLightning(backend, ttl=0), FakeSink(tmp_path))).get("/api/state").json()

    assert state(FakeLightning(tmp_path)) == state(live)
    assert len(state(FakeLightning(tmp_path))) == 1


def test_every_table_the_console_reads_is_captured():
    source = Path(console.__file__).read_text(encoding="utf-8")
    read = set(re.findall(r'\b(?:rows|latest)\("(\w+)"', source))
    assert read, 'no rows("...") or latest("...") calls found in console.py; update this test\'s pattern'
    assert read <= set(snapshot.READ_ORDER), f"add to snapshot.READ_ORDER: {sorted(read - set(snapshot.READ_ORDER))}"


def test_missing_table_removes_a_stale_file(source, tmp_path):
    (tmp_path / "dispatches.jsonl").write_text('{"key": "D-1", "value": {}}\n', encoding="utf-8")
    found = snapshot.capture(FakeLightning(source))
    assert found["dispatches"] is None
    snapshot.write(tmp_path, found)
    assert not (tmp_path / "dispatches.jsonl").exists()


def test_failed_query_writes_nothing(tmp_path, monkeypatch):
    class Failing:
        def query(self, sql, max_rows=200):
            if "crews" in sql:
                raise LightningError("HTTP 500")
            raise TableNotFound("missing")

    monkeypatch.setattr(snapshot, "live_lightning", Failing)
    assert snapshot.main([str(tmp_path / "snap")]) == 1
    assert not (tmp_path / "snap").exists()


def test_snapshot_keeps_every_sensor_reading_of_a_bridge_and_serves_them_newest_first(tmp_path):
    fixture = Path(__file__).parent / "fixtures" / "sensor-anomaly"
    live = tmp_path / "live"
    live.mkdir()
    for name in ("sensor_readings_scored", "hazard_events"):  # hazards say which bridges to read
        (live / f"{name}.jsonl").write_bytes((fixture / f"{name}.jsonl").read_bytes())
    saved = tmp_path / "saved"
    found = snapshot.capture(FakeLightning(live))
    assert "sensor_readings_scored" in snapshot.READ_ORDER
    assert len(found["sensor_readings_scored"]) == 71  # each SENSOR-hazard bridge's newest run, not the older run
    snapshot.write(saved, found)

    def served(directory):
        client = TestClient(create_app(CachedLightning(FakeLightning(directory), ttl=0), FakeSink(directory)))
        params = {"facility_id": "F-097", "run_id": "20261213T204204"}
        return client.get("/api/sensors", params=params).json()

    rows = served(saved)
    assert len(rows) == 32  # one-per-key dedupe would leave a single point; 24 readings before the first flag on
    assert [r["ts"] for r in rows] == sorted((r["ts"] for r in rows), reverse=True)
    assert rows == served(live)
