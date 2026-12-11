"""Console API against FakeLightning fed by a real drill dry run."""

import json

import pytest
from fastapi.testclient import TestClient

from scripts import drill
from scripts.console import FakeSink, create_app
from scripts.lightning_client import CachedLightning, FakeLightning


def dry_run(out, *extra):
    args = ["--drill", "--dry-run", str(out), "--speed", "1000", "--seed", "42", "--now", "2026-01-15T18:00:00Z"]
    assert drill.main([*args, *extra]) == 0


@pytest.fixture(scope="module")
def drill_dir(tmp_path_factory):
    out = tmp_path_factory.mktemp("drill-dry-run")
    dry_run(out, "--duration-min", "5")  # past the T+3:00 quake, before any expiry row
    # Two versions of one facility: the console must show only the newer one.
    base = {
        "name": "Alder Depot",
        "type": "DEPOT",
        "lat": 47.5,
        "lon": -122.3,
        "nws_zone": "WAZ315",
        "criticality": 1,
        "occupancy": 0,
        "source": "SIMULATED",
        "is_drill": True,
        "top_event_id": None,
        "top_kind": None,
    }
    versions = [
        ("F-001", {**base, "risk": "OK", "since": "2026-01-15T18:00:00.000Z"}),
        ("F-001", {**base, "risk": "HIGH", "since": "2026-01-15T18:03:00.000Z"}),
        ("F-002", {**base, "risk": "WATCH", "since": "2026-01-15T18:03:00.000Z"}),
    ]
    (out / "facility_state.jsonl").write_text(
        "".join(json.dumps({"key": k, "value": v}) + "\n" for k, v in versions), encoding="utf-8"
    )
    return out


@pytest.fixture
def client(drill_dir):
    app = create_app(CachedLightning(FakeLightning(drill_dir), ttl=0), FakeSink(drill_dir))
    yield TestClient(app)
    (drill_dir / "decisions.jsonl").unlink(missing_ok=True)


def test_drill_is_active_after_the_quake(client):
    assert client.get("/api/drill").json() == {"active": True}


def test_hazards_carry_source_and_is_drill(client):
    hazards = client.get("/api/hazards").json()
    assert [h["event_id"] for h in hazards] == ["DRILL-QUAKE-1"]
    assert (hazards[0]["source"], hazards[0]["is_drill"], hazards[0]["magnitude"]) == ("SIMULATED", True, 6.1)


def test_drill_inactive_once_every_hazard_expired(tmp_path):
    dry_run(tmp_path)  # the full 40 minutes ends with EXPIRED rows for both quakes
    c = TestClient(create_app(CachedLightning(FakeLightning(tmp_path), ttl=0), FakeSink(tmp_path)))
    assert c.get("/api/drill").json() == {"active": False}
    assert c.get("/api/hazards").json() == []


def test_state_rows_are_deduped_to_latest_version(client):
    state = {r["facility_id"]: r["risk"] for r in client.get("/api/state").json()}
    assert state == {"F-001": "HIGH", "F-002": "WATCH"}


def test_crews_and_shelters_return_latest_per_key(client):
    crews = client.get("/api/crews").json()
    assert len(crews) == 20 and all(c["telemetry"] == [] for c in crews)
    shelters = client.get("/api/shelters").json()
    assert len(shelters) == 4


def test_missing_tables_return_empty_lists(client):
    for path in ("dispatches", "sitreps", "zones"):
        r = client.get(f"/api/{path}")
        assert (r.status_code, r.json()) == (200, [])


def test_post_decision_appends_row_with_is_drill(client, drill_dir):
    body = {
        "action": "accept",
        "crew_id": "C-01",
        "facility_id": "F-001",
        "dispatch_id": "F-001>Q1-O1",
        "is_drill": True,
    }
    assert client.post("/api/decisions", json=body).status_code == 200
    [line] = (drill_dir / "decisions.jsonl").read_text(encoding="utf-8").splitlines()
    rec = json.loads(line)
    assert rec["key"] == "F-001>Q1-O1"
    assert rec["value"]["action"] == "ACCEPT" and rec["value"]["is_drill"] is True and rec["value"]["decided_at"]


def test_post_decision_rejects_unknown_action(client):
    body = {"action": "MAYBE", "crew_id": "c", "facility_id": "f", "dispatch_id": "d", "is_drill": False}
    assert client.post("/api/decisions", json=body).status_code == 422


def _write_rows(out, table, rows):
    lines = "".join(json.dumps({"key": k, "value": v}) + "\n" for k, v in rows)
    (out / f"{table}.jsonl").write_text(lines, encoding="utf-8")


def _flagged_client(tmp_path, *, drill_hazard):
    at = "2026-01-15T18:03:00.000Z"
    hazard = {"kind": "QUAKE", "severity": "Severe", "lat": 47.2, "lon": -122.4, "occurred_at": at}
    source = "SIMULATED" if drill_hazard else "USGS"
    _write_rows(tmp_path, "hazard_events", [("H-1", {**hazard, "source": source, "is_drill": drill_hazard})])
    state = {"name": "n", "type": "DEPOT", "risk": "HIGH", "source": "SIMULATED", "is_drill": True, "since": at}
    _write_rows(tmp_path, "facility_state", [("F-1", state), ("F-2", {**state, "source": "USGS", "is_drill": False})])
    return TestClient(create_app(CachedLightning(FakeLightning(tmp_path), ttl=0), FakeSink(tmp_path)))


def test_drill_flag_is_set_for_drill_rows_and_clear_for_real_ones(tmp_path):
    c = _flagged_client(tmp_path, drill_hazard=True)
    assert c.get("/api/drill").json() == {"active": True}  # drives the DRILL banner
    assert [h["is_drill"] for h in c.get("/api/hazards").json()] == [True]
    # The per-row DRILL chip reads is_drill straight from these rows.
    assert {r["facility_id"]: r["is_drill"] for r in c.get("/api/state").json()} == {"F-1": True, "F-2": False}


def test_no_drill_banner_for_real_only_hazards(tmp_path):
    c = _flagged_client(tmp_path, drill_hazard=False)
    assert c.get("/api/drill").json() == {"active": False}
    assert [h["is_drill"] for h in c.get("/api/hazards").json()] == [False]
