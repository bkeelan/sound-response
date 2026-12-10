"""The scripted drill, run through --dry-run: beats, invariants, and a golden fixture of the sensor values."""

import json
import os
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from scripts import drill

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "drill-golden.json"
NOW = "2026-01-15T18:00:00Z"
START = drill.parse_utc(NOW)
ARGS = ["--drill", "--dry-run", None, "--speed", "1000", "--seed", "42", "--now", NOW]


def run(tmp_path: Path, *extra: str) -> Path:
    out = tmp_path / "out"
    args = [str(out) if a is None else a for a in ARGS] + list(extra)
    assert drill.main(args) == 0
    return out


def rows(directory: Path, topic: str) -> list[dict]:
    with (directory / f"{topic}.jsonl").open(encoding="utf-8") as handle:
        return [json.loads(line) for line in handle]


def seconds(row_time: str) -> float:
    return (datetime.fromisoformat(row_time.replace("Z", "+00:00")) - START).total_seconds()


def summarize(out: Path) -> dict:
    shelters: dict[str, dict[int, int]] = {}
    for r in rows(out, "shelter_inventory"):
        t = seconds(r["value"]["as_of"])
        if t % 60 == 0:
            shelters.setdefault(r["key"], {})[int(t // 60)] = r["value"]["available_spaces"]
    bridges: dict[str, dict[int, float]] = {}
    for r in rows(out, "structure_telemetry"):
        t = seconds(r["value"]["ts"])
        if t % 60 == 0:
            bridges.setdefault(r["key"], {})[int(t // 60)] = round(r["value"]["accel_g"], 3)
    return {
        "hazard_events": rows(out, "hazard_events"),
        "shelter_available_per_minute": {k: [v[m] for m in sorted(v)] for k, v in sorted(shelters.items())},
        "bridge_accel_g_per_minute": {k: [v[m] for m in sorted(v)] for k, v in sorted(bridges.items())},
    }


@pytest.fixture(scope="module")
def out(tmp_path_factory) -> Path:
    return run(tmp_path_factory.mktemp("drill"))


def test_golden_fixture(out):
    actual = summarize(out)
    if os.environ.get("UPDATE_GOLDEN"):
        FIXTURE.write_text(json.dumps(actual, indent=1) + "\n", encoding="utf-8")
    assert actual == json.loads(FIXTURE.read_text(encoding="utf-8"))


def test_same_seed_is_deterministic(out, tmp_path):
    again = run(tmp_path)
    assert (again / "structure_telemetry.jsonl").read_bytes() == (out / "structure_telemetry.jsonl").read_bytes()


def test_beats(out):
    by_key = {}
    for r in rows(out, "hazard_events"):
        by_key.setdefault(r["key"], []).append(r["value"])
    q1, q2 = by_key["DRILL-QUAKE-1"], by_key["DRILL-QUAKE-2"]
    assert (q1[0]["magnitude"], q1[0]["depth_km"], seconds(q1[0]["occurred_at"])) == (6.1, 25.0, 180)
    assert (q2[0]["magnitude"], seconds(q2[0]["occurred_at"])) == (5.4, 600)
    for events in (q1, q2):
        assert events[0]["kind"] == "QUAKE"
        assert events[0]["headline"].startswith("DRILL: M")
        assert seconds(events[0]["expires_at"]) == 2400
        assert events[-1]["severity"] == "EXPIRED"
        assert seconds(events[-1]["occurred_at"]) == 2400
        assert len(events) == 2
    assert "DRILL-ROAD-1" not in by_key


def test_shelter_s02_drains_to_zero_by_sixteen_minutes(out):
    s02 = [r["value"] for r in rows(out, "shelter_inventory") if r["key"] == "S-02"]
    first_zero = min(seconds(v["as_of"]) for v in s02 if v["available_spaces"] == 0)
    assert first_zero <= 16 * 60
    assert all(v["available_spaces"] == 0 for v in s02 if seconds(v["as_of"]) >= first_zero)
    assert all(v["available_spaces"] > 0 for v in s02 if seconds(v["as_of"]) < first_zero)


def test_bridges_spike_only_inside_the_window(out):
    readings = [(seconds(r["value"]["ts"]), r["value"]["accel_g"]) for r in rows(out, "structure_telemetry")]
    assert len({r["key"] for r in rows(out, "structure_telemetry")}) == 8
    assert all(0.01 <= g <= 0.03 for t, g in readings if t < 180 or t > 300)
    spikes = [(t, g) for t, g in readings if g > 0.03]
    assert spikes
    assert all(180 <= t <= 300 and 0.25 <= g <= 0.6 for t, g in spikes)
    assert len({r["key"] for r in rows(out, "structure_telemetry") if r["value"]["accel_g"] > 0.2}) == 3


def test_every_hazard_row_is_simulated_drill(out):
    for r in rows(out, "hazard_events"):
        assert r["value"]["source"] == "SIMULATED"
        assert r["value"]["is_drill"] is True


def test_seed_counts(out):
    assert len(rows(out, "facilities")) == 120
    crews = rows(out, "crews")
    assert len(crews) == 20
    assert {c["value"]["status"] for c in crews} == {"AVAILABLE"}
    assert {c["value"]["type"] for c in crews} == {"STRUCTURAL", "UTILITY", "MEDICAL"}
    assert len({c["value"]["home_base"] for c in crews}) == 4
    assert {r["key"] for r in rows(out, "shelter_inventory")} == {"S-01", "S-02", "S-03", "S-04"}


def test_drill_flag_is_required(tmp_path, capsys):
    assert drill.main(["--dry-run", str(tmp_path / "out")]) == 2
    assert "DRILL" in capsys.readouterr().out
    assert not (tmp_path / "out").exists()


def test_seed_only_writes_the_world_once(tmp_path):
    out = tmp_path / "out"
    assert drill.main(["--drill", "--dry-run", str(out), "--seed-only", "--now", NOW]) == 0
    assert sorted(p.stem for p in out.glob("*.jsonl")) == ["crews", "facilities", "shelter_inventory"]
    assert len(rows(out, "shelter_inventory")) == 4


def test_road_and_auto_accept(tmp_path):
    out = run(tmp_path, "--with-road", "--auto-accept")
    road = [r["value"] for r in rows(out, "hazard_events") if r["key"] == "DRILL-ROAD-1"]
    assert [v["kind"] for v in road] == ["ROAD", "ROAD"]
    assert seconds(road[0]["occurred_at"]) == 1500
    assert road[0]["is_drill"] is True
    crews = [r for r in rows(out, "crews") if r["value"]["status"] == "EN_ROUTE"]
    assert [seconds(c["value"]["as_of"]) for c in crews] == [240, 660]  # 60 s after each quake
    telemetry = rows(out, "crew_telemetry")
    assert telemetry
    assert {t["key"] for t in telemetry} == {c["key"] for c in crews}
    assert all(seconds(t["value"]["ts"]) % 5 == 0 for t in telemetry)
    assert min(seconds(t["value"]["ts"]) for t in telemetry) > 240


def test_reset_tombstones_every_key(tmp_path):
    out = run(tmp_path)
    keys = json.loads((out / "drill.keys").read_text(encoding="utf-8"))
    assert drill.main(["--drill", "--dry-run", str(out), "--reset"]) == 0
    tombstones = [
        json.loads(line) for p in out.glob("*.reset.jsonl") for line in p.read_text(encoding="utf-8").splitlines()
    ]
    assert len(tombstones) == sum(len(v) for v in keys.values())
    assert all(t["value"] is None for t in tombstones)
    assert not (out / "drill.keys").exists()


def test_resume_collapses_what_is_already_due():
    events = drill.build_events(START, duration_min=10)
    resumed = drill._catch_up(events, START, 300)
    due = [e for e in resumed if e[0] <= START + timedelta(seconds=300)]
    assert len({(e[1], e[2]) for e in due}) == len(due)
    assert len(resumed) < len(events)
