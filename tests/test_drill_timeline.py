"""The drill timeline: scripts/drill_timeline.py builds it from snapshots, TimelineLightning plays it forward."""

import json
from pathlib import Path

from fastapi.testclient import TestClient

from scripts import drill_timeline
from scripts.console import FakeSink, create_app
from scripts.lightning_client import CachedLightning, TimelineLightning, is_timeline

TIMELINE = Path(__file__).resolve().parent.parent / "data" / "drill-timeline"


def _row(key, **value):
    return {"key": key, "value": value}


def _write(directory: Path, table: str, rows) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / f"{table}.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")


def test_select_frames_takes_every_nth_plus_the_beats_and_the_last():
    names = ["120000", "120030", "120100", "120130", "120200", "120230", "final", "115930"]
    assert drill_timeline.select_frames(names, "120000", "120230", 2) == ["120000", "120100", "120200", "120230"]
    assert drill_timeline.select_frames(names, "120000", "120200", 3, ["120030"]) == [
        "120000",
        "120030",
        "120130",
        "120200",
    ]


def test_frame_time_converts_local_wall_time_to_utc():
    assert drill_timeline.frame_time("124526", "2026-12-12", -8).strftime(drill_timeline.STAMP) == "2026-12-12 20:45:26"


def test_spans_store_an_unchanged_row_once_and_a_changed_or_returning_row_anew():
    a1, a2, b = _row("A", n=1), _row("A", n=2), _row("B", n=1)
    lines = drill_timeline.spans([[a1, b], [a1, b], [a2, b], [a2], [a2, b]])
    assert lines == [
        {"from": 0, "to": 1, "key": "A", "value": {"n": 1}},
        {"from": 0, "to": 2, "key": "B", "value": {"n": 1}},
        {"from": 2, "to": 4, "key": "A", "value": {"n": 2}},
        {"from": 4, "to": 4, "key": "B", "value": {"n": 1}},  # gone in frame 3, so a new line, not a stretch
    ]


def test_spans_keep_several_rows_per_key_for_trail_tables():
    p1, p2, p3 = _row("C-1", ts=1), _row("C-1", ts=2), _row("C-1", ts=3)
    lines = drill_timeline.spans([[p2, p1], [p3, p2]])
    assert [(r["value"]["ts"], r["from"], r["to"]) for r in lines] == [(2, 0, 1), (1, 0, 0), (3, 1, 1)]


def _snapshots(root: Path) -> Path:
    """Three snapshots 30 s apart (local 12:00:00 at UTC-8): a drill quake, then a card, then its replacement."""
    quake = _row("DRILL-QUAKE-1", occurred_at="2026-01-15 20:00:10.000000", is_drill=True, kind="EARTHQUAKE")
    o1 = _row("F-1>Q-O1", status="OFFERED", recommended_at="2026-01-15 20:00:40.000000", is_drill=True)
    o1_gone = _row("F-1>Q-O1", status="SUPERSEDED", recommended_at="2026-01-15 20:00:40.000000", is_drill=True)
    o2 = _row("F-1>Q-O2", status="OFFERED", recommended_at="2026-01-15 20:01:00.000000", is_drill=True)
    for name, cards in (("120000", []), ("120030", [o1]), ("120100", [o1_gone, o2])):
        _write(root / name, "hazard_events", [quake])
        _write(root / name, "dispatches", cards)
    decisions = [
        _row("F-1>Q-O2", decided_at="2026-01-15 20:00:45.500000", action="ACCEPT", is_drill=True),
        _row("F-9>Q-O1", decided_at="2026-01-15 21:00:00.000000", action="ACCEPT", is_drill=True),  # after the end
    ]
    _write(root / "final", "decisions", decisions)
    return root


def test_build_writes_a_timeline_whose_decisions_appear_at_their_decided_at(tmp_path):
    snaps, out = _snapshots(tmp_path / "snaps"), tmp_path / "timeline"
    args = ["--date", "2026-01-15", "--utc-offset", "-8", "--first", "120000", "--last", "120100"]
    decisions = ["--decisions", str(snaps / "final" / "decisions.jsonl")]
    assert drill_timeline.main([str(snaps), str(out), *args, *decisions]) == 0
    manifest = json.loads((out / "timeline.json").read_text(encoding="utf-8"))
    assert manifest["frames"] == ["2026-01-15 20:00:00", "2026-01-15 20:00:30", "2026-01-15 20:01:00"]
    assert manifest["drill_start"] == "2026-01-15 20:00:10"
    decided = [json.loads(line) for line in (out / "decisions.jsonl").read_text(encoding="utf-8").splitlines()]
    assert [(d["key"], d["from"], d["to"]) for d in decided] == [("F-1>Q-O2", 2, 2)]  # 20:00:45 -> the 20:01:00 frame
    hazards = (out / "hazard_events.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(hazards) == 1 and json.loads(hazards[0])["to"] == 2  # unchanged in all three frames: stored once
    assert is_timeline(out)


def test_timeline_advances_with_the_clock_at_its_speed_then_holds_the_last_frame(tmp_path):
    snaps, out = _snapshots(tmp_path / "snaps"), tmp_path / "timeline"
    drill_timeline.build(snaps, out, ["120000", "120030", "120100"], date="2026-01-15", utc_offset_h=-8)
    now = [100.0]
    backend = TimelineLightning(out, speed=10, clock=lambda: now[0])
    client = TestClient(create_app(CachedLightning(backend, ttl=0), FakeSink(tmp_path / "sink"), fake=True))

    def cards():
        return sorted((d["dispatch_id"], d["status"]) for d in client.get("/api/dispatches").json())

    assert cards() == []  # the clock starts at the first query, not at construction
    assert client.get("/api/drill").json()["replay"]["label"] == "T-0:10 of 0:50, 10x"
    now[0] += 2.9  # 29 drill seconds: still frame 0
    assert cards() == []
    now[0] += 0.1
    assert cards() == [("F-1>Q-O1", "OFFERED")]
    now[0] += 3
    assert cards() == [("F-1>Q-O1", "SUPERSEDED"), ("F-1>Q-O2", "OFFERED")]
    now[0] += 600
    replay = client.get("/api/drill").json()["replay"]
    assert replay["ended"] and replay["label"] == "T+0:50 of 0:50, 10x"
    assert len(cards()) == 2


def test_the_committed_timeline_ends_on_the_static_replay():
    """The timeline's last frame is the data/drill-replay snapshot, with all 8 recorded decisions."""
    backend = TimelineLightning(TIMELINE, speed=1e9, clock=iter([0.0] + [1.0] * 100).__next__)
    backend.frame()
    assert backend.position()["ended"]
    replay = TIMELINE.parent / "drill-replay"
    for table in ("dispatches", "sitreps", "decisions", "facility_state"):
        with (replay / f"{table}.jsonl").open(encoding="utf-8") as handle:
            want = sorted(json.dumps({"key": r["key"], **r["value"]}, sort_keys=True) for r in map(json.loads, handle))
        assert sorted(json.dumps(r, sort_keys=True) for r in backend._load(table)) == want, table
    first = TimelineLightning(TIMELINE, clock=lambda: 0.0)
    assert first._load("dispatches") == [] and first._load("decisions") == []
    assert all(r["is_drill"] for r in backend._load("dispatches"))  # the DRILL invariant survives the conversion


def test_main_fake_plays_a_timeline_at_the_given_speed_and_a_snapshot_stays_static(tmp_path, monkeypatch):
    import uvicorn

    from scripts import console, local_port

    captured = []
    monkeypatch.setattr(console, "REPO_TMP", tmp_path / "repo-tmp")
    monkeypatch.setattr(console.local_kafka, "enabled", lambda local: False)
    monkeypatch.setattr(local_port, "ensure_port_free", lambda *a, **k: None)
    monkeypatch.setattr(uvicorn, "run", lambda app, **k: captured.append(app))
    assert console.main(["--fake", str(TIMELINE), "--speed", "20"]) == 0
    replay = TestClient(captured[-1]).get("/api/drill").json()["replay"]
    assert replay["label"].startswith("T-0:10 of ") and replay["label"].endswith(", 20x") and not replay["ended"]
    assert console.main(["--fake", str(TIMELINE.parent / "drill-replay")]) == 0
    assert "replay" not in TestClient(captured[-1]).get("/api/drill").json()
