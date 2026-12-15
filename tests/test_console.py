"""Console API against FakeLightning fed by a real drill dry run."""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from scripts import drill
from scripts.console import FakeSink, create_app, sort_dispatches
from scripts.lightning_client import CachedLightning, FakeLightning, LightningError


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
    assert client.get("/api/drill").json() == {"active": True, "fake": False}


def test_hazards_carry_source_and_is_drill(client):
    hazards = client.get("/api/hazards").json()
    assert [h["event_id"] for h in hazards] == [
        drill.event_id(drill.QUAKES[0], drill.parse_utc("2026-01-15T18:00:00Z"))
    ]
    assert (hazards[0]["source"], hazards[0]["is_drill"], hazards[0]["magnitude"]) == ("SIMULATED", True, 6.1)


def test_drill_inactive_once_every_hazard_expired(tmp_path):
    dry_run(tmp_path)  # the full 40 minutes ends with EXPIRED rows for both quakes
    c = TestClient(create_app(CachedLightning(FakeLightning(tmp_path), ttl=0), FakeSink(tmp_path)))
    assert c.get("/api/drill").json() == {"active": False, "fake": False}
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
    for path in ("dispatches", "zones"):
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
    assert c.get("/api/drill").json() == {"active": True, "fake": False}  # drives the DRILL banner
    assert [h["is_drill"] for h in c.get("/api/hazards").json()] == [True]
    # The per-row DRILL chip reads is_drill straight from these rows.
    assert {r["facility_id"]: r["is_drill"] for r in c.get("/api/state").json()} == {"F-1": True, "F-2": False}


def test_no_drill_banner_for_real_only_hazards(tmp_path):
    c = _flagged_client(tmp_path, drill_hazard=False)
    assert c.get("/api/drill").json() == {"active": False, "fake": False}
    assert [h["is_drill"] for h in c.get("/api/hazards").json()] == [False]


def _dispatch_client(tmp_path):
    """Hand-written dispatches in the data-model shape: a drill re-plan for F-1 and a real-hazard offer for F-2."""
    first = {
        "facility_id": "F-1",
        "event_id": "Q1",
        "option_n": 1,
        "crew_id": "C-04",
        "eta_min": 12,
        "shelter_id": "S-02",
        "reason": "DRILL: nearest structural crew; S-02 has space",
        "status": "OFFERED",
        "source": "SIMULATED",
        "is_drill": True,
        "recommended_at": "2026-01-15T18:03:30.000Z",
        "superseded_by": None,
    }
    replan = {
        **first,
        "option_n": 2,
        "shelter_id": "S-03",
        "reason": "DRILL: S-02 is full; S-03 has space",
        "recommended_at": "2026-01-15T18:15:30.000Z",
    }
    real = {
        **first,
        "facility_id": "F-2",
        "event_id": "N1",
        "crew_id": "C-09",
        "eta_min": 7,
        "shelter_id": None,
        "reason": "nearest utility crew",
        "source": "NWS",
        "is_drill": False,
        "recommended_at": "2026-01-15T18:10:00.000Z",
    }
    _write_rows(
        tmp_path,
        "dispatches",
        [
            ("F-1>Q1-O1", first),
            ("F-1>Q1-O2", replan),
            ("F-2>N1-O1", real),
            # The superseding write keeps recommended_at, so only arrival order says it is the newer version.
            ("F-1>Q1-O1", {**first, "status": "SUPERSEDED", "superseded_by": "F-1>Q1-O2"}),
        ],
    )
    return TestClient(create_app(CachedLightning(FakeLightning(tmp_path), ttl=0), FakeSink(tmp_path)))


def test_dispatch_feed_keeps_the_superseded_version_on_a_recommended_at_tie(tmp_path):
    rows = {r["dispatch_id"]: r for r in _dispatch_client(tmp_path).get("/api/dispatches").json()}
    assert {k: r["status"] for k, r in rows.items()} == {
        "F-1>Q1-O1": "SUPERSEDED",
        "F-1>Q1-O2": "OFFERED",
        "F-2>N1-O1": "OFFERED",
    }
    assert rows["F-1>Q1-O1"]["superseded_by"] == "F-1>Q1-O2"
    card = rows["F-1>Q1-O2"]
    assert (card["crew_id"], card["eta_min"], card["shelter_id"]) == ("C-04", 12, "S-03")
    assert card["reason"].startswith("DRILL:")


def test_dispatch_feed_groups_by_facility_with_the_replacement_above(tmp_path):
    rows = _dispatch_client(tmp_path).get("/api/dispatches").json()
    assert [r["dispatch_id"] for r in rows] == ["F-1>Q1-O2", "F-1>Q1-O1", "F-2>N1-O1"]
    # The per-card DRILL chip reads is_drill straight from these rows.
    assert [(r["is_drill"], r["source"]) for r in rows] == [(True, "SIMULATED"), (True, "SIMULATED"), (False, "NWS")]


def test_superseded_sorts_below_a_replacement_with_the_same_timestamp():
    at = "2026-01-15T18:03:30.000Z"
    old = {"dispatch_id": "a", "facility_id": "F-1", "status": "SUPERSEDED", "recommended_at": at}
    new = {"dispatch_id": "b", "facility_id": "F-1", "status": "OFFERED", "recommended_at": at}
    assert [r["dispatch_id"] for r in sort_dispatches([old, new])] == ["b", "a"]


def test_a_re_plan_chain_with_one_timestamp_renders_newest_first():
    at = "2026-01-15T18:03:30.000Z"
    a = {"dispatch_id": "A", "facility_id": "F-1", "status": "SUPERSEDED", "superseded_by": "B", "recommended_at": at}
    b = {"dispatch_id": "B", "facility_id": "F-1", "status": "SUPERSEDED", "superseded_by": "C", "recommended_at": at}
    c = {"dispatch_id": "C", "facility_id": "F-1", "status": "OFFERED", "superseded_by": None, "recommended_at": at}
    for rows in ([a, b, c], [c, b, a], [b, a, c]):
        assert [r["dispatch_id"] for r in sort_dispatches(rows)] == ["C", "B", "A"]


class _OldestFirstOnTies:
    """Lightning stand-in that returns a tie in the worst order: the OFFERED version before the SUPERSEDED one."""

    def query(self, sql, max_rows=200):
        at = "2026-01-15T18:03:30.000Z"
        row = {"key": "F-1>Q1-O1", "facility_id": "F-1", "recommended_at": at, "is_drill": True}
        if "`dispatches`" not in sql:
            return []
        return [{**row, "status": "OFFERED"}, {**row, "status": "SUPERSEDED", "superseded_by": "F-1>Q1-O2"}]


def test_dispatch_tie_resolves_by_status_whatever_order_lightning_returns(tmp_path):
    c = TestClient(create_app(_OldestFirstOnTies(), FakeSink(tmp_path)))
    [row] = c.get("/api/dispatches").json()
    assert row["status"] == "SUPERSEDED"


# What Flink registers for `decisions` (sql/27-source-decisions.sql: decided_at TIMESTAMP(3), is_drill NOT NULL):
# a nullable local-timestamp-millis long, not the timestamp-millis the inline producer schema uses.
REGISTERED_DECISIONS = {
    "type": "record",
    "name": "decisions",
    "fields": [
        {"name": "key", "type": "string"},
        {"name": "decided_at", "type": ["null", {"type": "long", "logicalType": "local-timestamp-millis"}]},
        {"name": "action", "type": ["null", "string"]},
        {"name": "crew_id", "type": ["null", "string"]},
        {"name": "facility_id", "type": ["null", "string"]},
        {"name": "is_drill", "type": "boolean"},
    ],
}


class RecordingSink:
    def __init__(self):
        self.sent = []

    def publish(self, topic, key, value):
        self.sent.append((topic, key, value))

    def flush(self):
        pass


def test_decision_value_serializes_against_the_registered_schema(tmp_path):
    import io

    import fastavro

    sink = RecordingSink()
    client = TestClient(create_app(FakeLightning(tmp_path), sink))
    body = {"action": "accept", "crew_id": "C-01", "facility_id": "F-001", "dispatch_id": "d1", "is_drill": True}
    r = client.post("/api/decisions", json=body)
    assert r.status_code == 200 and r.json()["decided_at"].endswith("Z")
    [(_, key, value)] = sink.sent
    parsed = fastavro.parse_schema(REGISTERED_DECISIONS)
    fastavro.schemaless_writer(io.BytesIO(), parsed, {"key": key, **value})
    # The old string value is what the live 502 was about; keep proving the schema rejects it.
    with pytest.raises(ValueError, match="do not match"):
        fastavro.schemaless_writer(
            io.BytesIO(), parsed, {"key": key, **value, "decided_at": "2026-12-12T05:57:59.179Z"}
        )


def test_failed_publish_is_logged_and_still_502(caplog, tmp_path):
    class BrokenSink(RecordingSink):
        def publish(self, topic, key, value):
            raise RuntimeError("broker down")

    client = TestClient(create_app(FakeLightning(tmp_path), BrokenSink()))
    body = {"action": "accept", "crew_id": "C-01", "facility_id": "F-001", "dispatch_id": "d1", "is_drill": True}
    with caplog.at_level("WARNING", logger="uvicorn.error"):
        r = client.post("/api/decisions", json=body)
    assert r.status_code == 502 and "broker down" in r.json()["detail"]
    assert any(rec.exc_info for rec in caplog.records)


def test_fake_flag_and_decisions_stay_out_of_the_replay_directory(drill_dir, tmp_path):
    sink_dir = tmp_path / "decisions"
    c = TestClient(create_app(CachedLightning(FakeLightning(drill_dir), ttl=0), FakeSink(sink_dir), fake=True))
    assert c.get("/api/drill").json()["fake"] is True
    body = {
        "action": "accept",
        "crew_id": "C-01",
        "facility_id": "F-001",
        "dispatch_id": "F-001>Q1-O1",
        "is_drill": True,
    }
    assert c.post("/api/decisions", json=body).status_code == 200
    assert (sink_dir / "decisions.jsonl").exists() and not (drill_dir / "decisions.jsonl").exists()


def test_main_fake_writes_decisions_under_the_repo_tmp_not_the_replay_directory(drill_dir, tmp_path, monkeypatch):
    """The real --fake wiring: main() chooses the sink, so build_app-level tests cannot see it."""
    import shutil

    import uvicorn

    from scripts import console, local_port

    replay = tmp_path / "replay"
    shutil.copytree(drill_dir, replay)
    repo_tmp = tmp_path / "repo-tmp"
    captured = {}
    monkeypatch.setattr(console, "REPO_TMP", repo_tmp)
    monkeypatch.setattr(console.local_kafka, "enabled", lambda local: False)
    monkeypatch.setattr(local_port, "ensure_port_free", lambda *a, **k: None)
    monkeypatch.setattr(uvicorn, "run", lambda app, **k: captured.update(app=app))
    assert console.main(["--fake", str(replay)]) == 0
    client = TestClient(captured["app"])
    assert client.get("/api/drill").json()["fake"] is True
    body = {
        "action": "accept",
        "crew_id": "C-01",
        "facility_id": "F-001",
        "dispatch_id": "F-001>Q1-O1",
        "is_drill": True,
    }
    assert client.post("/api/decisions", json=body).status_code == 200
    assert (repo_tmp / "decisions.jsonl").read_text(encoding="utf-8").count("F-001>Q1-O1") == 1
    assert not (replay / "decisions.jsonl").exists()


def test_drill_stays_active_while_drill_cards_remain_after_the_hazard_is_gone(tmp_path):
    c = _flagged_client(tmp_path, drill_hazard=False)  # only a real hazard is active
    assert c.get("/api/drill").json()["active"] is False
    offer = {"facility_id": "F-1", "event_id": "Q1", "option_n": 1, "crew_id": "C-01", "status": "OFFERED"}
    offer |= {"is_drill": True, "recommended_at": "2026-01-15T18:03:30.000Z"}
    _write_rows(tmp_path, "dispatches", [("F-1>Q1-O1", offer)])
    assert c.get("/api/drill").json()["active"] is True


SITREP_FIXTURE = Path(__file__).parent / "fixtures" / "sitreps"


def test_sitreps_returns_the_newest_report_per_zone():
    c = TestClient(create_app(CachedLightning(FakeLightning(SITREP_FIXTURE), ttl=0), FakeSink(SITREP_FIXTURE)))
    got = {r["nws_zone"]: r for r in c.get("/api/sitreps").json()}
    assert sorted(got) == ["WAZ316", "WAZ317"]
    assert got["WAZ316"]["facilities_high"] == 18  # the 05:43 row, not the 05:41 one
    assert all(r["is_drill"] and r["source"] == "SIMULATED" and r["report"].startswith("DRILL: ") for r in got.values())


def test_sitreps_is_empty_when_the_table_is_missing(client):
    assert client.get("/api/sitreps").json() == []


class _SitrepsBroken(FakeLightning):
    def query(self, sql, *args):
        if "sitreps" in sql:
            raise LightningError("Lightning is down")
        return super().query(sql, *args)


def test_a_failing_sitreps_read_is_an_empty_list_and_the_rest_still_serves(drill_dir):
    c = TestClient(create_app(CachedLightning(_SitrepsBroken(drill_dir), ttl=0), FakeSink(drill_dir)))
    assert c.get("/api/sitreps").json() == []
    assert c.get("/api/state").status_code == 200 and c.get("/api/dispatches").status_code == 200


def _decision(at, action, dispatch="F-001>Q1-O1"):
    value = {"decided_at": at, "action": action, "crew_id": "C-01", "facility_id": "F-001", "is_drill": True}
    return json.dumps({"key": dispatch, "value": value}) + "\n"


def test_decisions_returns_the_newest_decision_per_dispatch(tmp_path):
    (tmp_path / "decisions.jsonl").write_text(
        _decision("2026-12-12 05:00:00.000000", "ACCEPT")
        + _decision("2026-12-12 05:05:00.000000", "REJECT")
        + _decision("2026-12-12 05:01:00.000000", "ACCEPT", "F-002>Q1-O1"),
        encoding="utf-8",
    )
    c = TestClient(create_app(CachedLightning(FakeLightning(tmp_path), ttl=0), FakeSink(tmp_path)))
    got = {r["dispatch_id"]: r for r in c.get("/api/decisions").json()}
    assert sorted(got) == ["F-001>Q1-O1", "F-002>Q1-O1"]
    assert got["F-001>Q1-O1"]["action"] == "REJECT" and got["F-001>Q1-O1"]["is_drill"] is True


def test_decisions_under_fake_also_reads_the_file_the_console_writes(tmp_path):
    replay, tmp = tmp_path / "replay", tmp_path / "tmp"
    replay.mkdir()
    (replay / "decisions.jsonl").write_text(_decision("2026-12-12 05:00:00.000000", "ACCEPT"), encoding="utf-8")
    sink = FakeSink(tmp)
    c = TestClient(create_app(CachedLightning(FakeLightning(replay), ttl=0), sink, fake=True))
    body = {
        "action": "reject",
        "crew_id": "C-01",
        "facility_id": "F-001",
        "dispatch_id": "F-001>Q1-O1",
        "is_drill": True,
    }
    assert c.post("/api/decisions", json=body).status_code == 200
    [row] = c.get("/api/decisions").json()  # the console's own, newer REJECT wins over the replay's ACCEPT
    assert row["dispatch_id"] == "F-001>Q1-O1" and row["action"] == "REJECT"
    assert len(c.get("/api/decisions").json()) == 1  # a second read does not double the cached rows


def test_decisions_is_empty_when_the_table_is_missing(client):
    assert client.get("/api/decisions").json() == []


class _DecisionsBroken(FakeLightning):
    def query(self, sql, *args):
        if "decisions" in sql:
            raise LightningError("Lightning is down")
        return super().query(sql, *args)


def test_a_failing_decisions_read_is_an_empty_list_and_the_rest_still_serves(drill_dir):
    c = TestClient(create_app(CachedLightning(_DecisionsBroken(drill_dir), ttl=0), FakeSink(drill_dir)))
    assert c.get("/api/decisions").json() == []
    assert c.get("/api/state").status_code == 200 and c.get("/api/dispatches").status_code == 200


SENSOR_FIXTURE = Path(__file__).parent / "fixtures" / "sensor-anomaly"


def _sensor_client(tmp_path, *, scored=True):
    for f in SENSOR_FIXTURE.glob("*.jsonl"):
        if scored or f.name != "sensor_readings_scored.jsonl":
            (tmp_path / f.name).write_bytes(f.read_bytes())
    return TestClient(create_app(CachedLightning(FakeLightning(tmp_path), ttl=0), FakeSink(tmp_path)))


def test_sensor_hazard_and_elevated_bridge_come_through_with_the_drill_flags(tmp_path):
    c = _sensor_client(tmp_path)
    by_id = {h["event_id"]: h for h in c.get("/api/hazards").json()}
    h = by_id["DRILL-SENSOR-20261213T204204-F-097"]
    assert by_id["DRILL-SENSOR-20261213T2042-F-098"]["facility_id"] == "F-098"  # the pre-seconds run id still reads
    assert h["event_id"] == "DRILL-SENSOR-20261213T204204-F-097"
    assert (h["kind"], h["facility_id"], h["lat"], h["source"], h["is_drill"]) == (
        "SENSOR",
        "F-097",
        None,
        "SIMULATED",
        True,
    )
    assert h["headline"].startswith("DRILL: Bridge sensor anomaly")
    f = {r["facility_id"]: r for r in c.get("/api/state").json()}["F-097"]
    assert (f["risk"], f["top_kind"], f["is_drill"]) == ("WATCH", "SENSOR", True)


def test_sensors_returns_the_window_around_the_first_flagged_reading_newest_first(tmp_path):
    rows = (
        _sensor_client(tmp_path)
        .get("/api/sensors", params={"facility_id": "F-097", "run_id": "20261213T204204"})
        .json()
    )
    # The fixture's run has 70 readings and its first flag is the 63rd: 24 readings before it up to the newest.
    assert len(rows) == 70 - (62 - 24)
    assert any(r["by_ml"] for r in rows) and rows[-1]["ts"] == "2026-12-13 20:45:10.000000"
    assert {r["run_id"] for r in rows} == {"20261213T204204"}
    assert [r["ts"] for r in rows] == sorted((r["ts"] for r in rows), reverse=True)
    assert (rows[0]["accel_g"], rows[0]["upper_bound"], rows[0]["is_drill"]) == (0.34, 0.04, True)


def test_sensors_without_a_run_uses_the_newest_run_seen_for_the_facility(tmp_path):
    rows = _sensor_client(tmp_path).get("/api/sensors", params={"facility_id": "F-097"}).json()
    assert len(rows) == 32 and {r["run_id"] for r in rows} == {"20261213T204204"}  # not blended with 20261212T200000


def _long_run(tmp_path, *, flag_at, total):
    """One bridge, one run, a reading every 5 s; flagged from reading `flag_at` for two readings."""
    t0 = datetime(2026, 12, 14, 15, 0, 0, tzinfo=timezone.utc)
    lines = []
    for i in range(total):
        ts = (t0 + timedelta(seconds=5 * i)).strftime("%Y-%m-%d %H:%M:%S.000000")
        flagged = flag_at is not None and flag_at <= i < flag_at + 2
        value = {
            "facility_id": "F-097",
            "ts": ts,
            "accel_g": 0.13 if flagged else 0.02,
            "upper_bound": 0.04,
            "by_ml": flagged,
            "by_rule": False,
            "source": "SIMULATED",
            "is_drill": True,
            "run_id": "R1",
        }
        lines.append(json.dumps({"key": "F-097", "value": value}))
    (tmp_path / "sensor_readings_scored.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return TestClient(create_app(CachedLightning(FakeLightning(tmp_path), ttl=0), FakeSink(tmp_path)))


def test_sensors_keeps_the_flagged_reading_in_view_after_the_old_live_window_would_have_lost_it(tmp_path):
    # 300 readings (25 minutes) with the flag at reading 50: more than one Lightning page, and the flag is 250 readings
    # (about 21 minutes) behind the newest, far outside the newest 60.
    rows = _long_run(tmp_path, flag_at=50, total=300).get("/api/sensors", params={"facility_id": "F-097"}).json()
    assert [r["by_ml"] for r in rows].count(True) == 2
    assert len(rows) == 24 + 60 + 1 and len(rows) <= 200
    assert [r["ts"] for r in rows] == sorted((r["ts"] for r in rows), reverse=True)
    assert rows[-1]["ts"] == "2026-12-14 15:02:10.000000"  # reading 26, 24 before the flag


def test_sensors_without_a_flag_serves_the_newest_sixty(tmp_path):
    rows = _long_run(tmp_path, flag_at=None, total=300).get("/api/sensors", params={"facility_id": "F-097"}).json()
    assert len(rows) == 60 and rows[0]["ts"] == "2026-12-14 15:24:55.000000"


def test_sensors_reads_a_run_id_without_seconds(tmp_path):
    [row] = _sensor_client(tmp_path).get("/api/sensors", params={"facility_id": "F-098"}).json()
    assert (row["run_id"], row["by_ml"], row["by_rule"]) == ("20261213T2042", True, False)


def test_sensors_for_another_facility_or_run_is_empty(tmp_path):
    c = _sensor_client(tmp_path)
    assert c.get("/api/sensors", params={"facility_id": "F-001"}).json() == []
    assert c.get("/api/sensors", params={"facility_id": "F-097", "run_id": "nope"}).json() == []


def test_sensors_is_empty_without_a_scored_readings_table(tmp_path):
    r = _sensor_client(tmp_path, scored=False).get("/api/sensors", params={"facility_id": "F-097"})
    assert (r.status_code, r.json()) == (200, [])


def test_the_page_has_no_forecasting_claims():
    static = Path(__file__).parent.parent / "scripts" / "static"
    text = "".join(p.read_text(encoding="utf-8") for p in static.iterdir() if p.suffix in (".js", ".html")).lower()
    for phrase in ("predict", "early warning", "earthquake detected"):
        assert phrase not in text


def test_sensors_serves_several_readings_per_bridge_from_a_timeline_replay_newest_first(tmp_path):
    from scripts import drill_timeline
    from scripts.lightning_client import TimelineLightning

    rows = [
        json.loads(line) for line in (SENSOR_FIXTURE / "sensor_readings_scored.jsonl").read_text("utf-8").splitlines()
    ]
    early = [r for r in rows if r["value"]["ts"] < "2026-12-13 20:42:20"]
    snapshots = tmp_path / "snaps"
    for name, held in (("120000", early), ("120030", rows)):
        (snapshots / name).mkdir(parents=True)
        (snapshots / name / "sensor_readings_scored.jsonl").write_text(
            "".join(json.dumps(r) + "\n" for r in held), encoding="utf-8"
        )
    out = tmp_path / "timeline"
    drill_timeline.build(snapshots, out, ["120000", "120030"], date="2026-12-13", utc_offset_h=-8)
    now = [0.0]
    replay = TimelineLightning(out, speed=1.0, clock=lambda: now[0])
    c = TestClient(create_app(CachedLightning(replay, ttl=0), FakeSink(out)))
    params = {"facility_id": "F-097", "run_id": "20261213T204204"}
    first = c.get("/api/sensors", params=params).json()
    assert 0 < len(first) < 32 and len(first) == len({r["ts"] for r in first})
    now[0] = 1000.0  # past the last frame
    last = c.get("/api/sensors", params=params).json()
    assert len(last) == 32 and len(last) > len(first)
    assert [r["ts"] for r in last] == sorted((r["ts"] for r in last), reverse=True)
    assert {r["run_id"] for r in last} == {"20261213T204204"} and {r["facility_id"] for r in last} == {"F-097"}
