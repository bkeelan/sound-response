"""uv run snapshot: a snapshot served by FakeLightning must answer the console exactly as its source did."""

import json

import pytest
from fastapi.testclient import TestClient

from scripts import drill, snapshot
from scripts.console import FakeSink, create_app
from scripts.lightning_client import CachedLightning, FakeLightning, LightningError, TableNotFound

ENDPOINTS = ("state", "zones", "hazards", "drill", "crews", "shelters", "dispatches", "sitreps")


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
    """Each endpoint's rows as a sorted list: rows tied on the order column (every crew's first `as_of`) come back
    in live order only when FakeLightning breaks DESC ties by later line first, so compare contents, not order."""
    client = TestClient(create_app(CachedLightning(FakeLightning(directory), ttl=0), FakeSink(directory)))
    found = {e: client.get(f"/api/{e}").json() for e in ENDPOINTS}
    return {e: sorted(json.dumps(r, sort_keys=True) for r in v) if isinstance(v, list) else v for e, v in found.items()}


def test_replayed_snapshot_answers_like_its_source(source, tmp_path):
    snapshot.write(tmp_path, snapshot.capture(FakeLightning(source)))
    assert answers(tmp_path) == answers(source)
    assert json.loads(answers(tmp_path)["state"][0])["risk"] == "HIGH"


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
