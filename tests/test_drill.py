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
QUAKE_1, QUAKE_2 = (drill.event_id(q, START) for q in drill.QUAKES)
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
    q1, q2 = by_key[QUAKE_1], by_key[QUAKE_2]
    assert (q1[0]["magnitude"], q1[0]["depth_km"], seconds(q1[0]["occurred_at"])) == (6.1, 25.0, 180)
    assert (q2[0]["magnitude"], seconds(q2[0]["occurred_at"])) == (5.4, 600)
    for events in (q1, q2):
        assert events[0]["kind"] == "QUAKE"
        assert events[0]["headline"].startswith("DRILL: M")
        assert seconds(events[0]["expires_at"]) == 2400
        assert events[-1]["severity"] == "EXPIRED"
        assert seconds(events[-1]["occurred_at"]) == 2400
        assert len(events) == 2
    assert not [k for k in by_key if k.startswith("DRILL-ROAD-")]


def test_run_id_is_the_start_clock_and_safe_inside_flink_keys():
    assert drill.run_id(START) == "20260115T180000"
    assert drill.run_id(drill.parse_utc("2026-01-15T10:07:59-08:00")) == "20260115T180759"  # UTC whatever the offset
    assert not set(">#|") & set(drill.run_id(START))


def test_event_ids_are_per_run_and_keep_the_drill_prefix():
    assert QUAKE_1 == "DRILL-QUAKE-1-20260115T180000"
    later = START + timedelta(minutes=1)
    assert drill.event_id(drill.QUAKES[0], later) != QUAKE_1
    assert drill.event_id(drill.ROAD, START) == "DRILL-ROAD-1-20260115T180000"


def test_two_runs_share_no_hazard_key(tmp_path):
    keys = [
        {r["key"] for r in rows(run(tmp_path / str(n), "--now", now), "hazard_events")}
        for n, now in enumerate(("2026-01-15T18:00:00Z", "2026-01-15T19:30:00Z"))
    ]
    assert not keys[0] & keys[1]
    assert all(k.startswith("DRILL-") for k in keys[0] | keys[1])


def test_telemetry_rows_carry_source_is_drill_and_run_id(out):
    values = [r["value"] for r in rows(out, "structure_telemetry")]
    assert {(v["source"], v["is_drill"], v["run_id"]) for v in values} == {("SIMULATED", True, "20260115T180000")}


def test_sensor_event_id_literal():
    # The Flink statement that raises sensor anomalies builds this same string; the format is shared by contract.
    assert drill.sensor_event_id("20260115T180000", "F-097") == "DRILL-SENSOR-20260115T180000-F-097"


def test_drill_ends_each_spiked_bridge_with_an_expired_sensor_row(out):
    sensor = {r["key"]: r["value"] for r in rows(out, "hazard_events") if r["value"]["kind"] == "SENSOR"}
    spiked = {r["key"] for r in rows(out, "structure_telemetry") if r["value"]["accel_g"] > 0.2}
    assert set(sensor) == {drill.sensor_event_id("20260115T180000", f) for f in spiked | {"F-097"}}
    for key, v in sensor.items():
        assert v["facility_id"] == key.removeprefix("DRILL-SENSOR-20260115T180000-")
        assert (v["severity"], v["source"], v["is_drill"]) == ("EXPIRED", "SIMULATED", True)
        assert seconds(v["occurred_at"]) == 2400
        assert v["headline"].startswith("DRILL:")


def test_reset_reaches_sensor_rows(out):
    keys = json.loads((out / "drill.keys").read_text(encoding="utf-8"))["hazard_events"]
    assert {drill.sensor_event_id("20260115T180000", f) for f in ("F-065", "F-070", "F-071", "F-097")} <= set(keys)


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
    assert all(180 <= t <= 300 for t, g in spikes)
    inner = {r["key"] for r in rows(out, "structure_telemetry") if r["value"]["accel_g"] > drill.RULE_ACCEL_G}
    assert inner == {"F-065", "F-070", "F-071"}
    assert all(0.25 <= g <= 0.6 for t, g in spikes if g > drill.RULE_ACCEL_G)


def test_outer_ring_bridge_spikes_under_the_rule_threshold(out):
    f097 = [
        (seconds(r["value"]["ts"]), r["value"]["accel_g"])
        for r in rows(out, "structure_telemetry")
        if r["key"] == "F-097"
    ]
    inside = [g for t, g in f097 if 180 <= t <= 300]
    assert max(inside) < drill.RULE_ACCEL_G
    assert max(inside) >= 0.08 and min(inside) >= 0.08
    assert all(0.01 <= g <= 0.03 for t, g in f097 if t < 180 or t > 300)


def test_the_only_outer_ring_bridge_for_the_drill_quake_is_f097():
    bridges = [f for f in FACILITIES if f["type"] == "BRIDGE"]
    assert [f["facility_id"] for f in drill.outer_ring_bridges(bridges, drill.QUAKES[0])] == ["F-097"]


def test_short_sensor_only_run_still_ends_its_anomalies_at_its_own_end(tmp_path):
    out = run(tmp_path, "--sensor-only", "--duration-min", "10")
    expired = [r["value"] for r in rows(out, "hazard_events")]
    assert len(expired) == 4
    assert {seconds(v["occurred_at"]) for v in expired} == {600}
    assert {v["severity"] for v in expired} == {"EXPIRED"}


def test_reset_after_two_runs_covers_both_runs_keys(tmp_path):
    first = run(tmp_path, "--now", "2026-01-15T18:00:00Z")
    run(tmp_path, "--now", "2026-01-15T18:00:05Z", "--with-road")
    assert drill.main(["--drill", "--dry-run", str(first), "--reset"]) == 0
    tombstoned = {
        json.loads(line)["key"]
        for p in first.glob("hazard_events.reset.jsonl")
        for line in p.read_text("utf-8").splitlines()
    }
    for run_id_ in ("20260115T180000", "20260115T180005"):
        assert drill.event_id(drill.QUAKES[0], drill.parse_utc(f"2026-01-15T18:00:{run_id_[-2:]}Z")) in tombstoned
        assert drill.sensor_event_id(run_id_, "F-097") in tombstoned


def test_reset_after_a_sensor_only_run_still_covers_the_full_run(tmp_path):
    out = run(tmp_path)
    run(tmp_path, "--sensor-only", "--now", "2026-01-15T19:00:00Z")
    assert drill.main(["--drill", "--dry-run", str(out), "--reset"]) == 0
    tombstoned = {
        (p.name.split(".")[0], json.loads(line)["key"])
        for p in out.glob("*.reset.jsonl")
        for line in p.read_text("utf-8").splitlines()
    }
    assert ("hazard_events", QUAKE_1) in tombstoned
    assert ("crews", "C-01") in tombstoned
    assert ("hazard_events", drill.sensor_event_id("20260115T190000", "F-097")) in tombstoned


def test_sensor_only_writes_just_telemetry(tmp_path):
    out = run(tmp_path, "--sensor-only", "--with-road", "--auto-accept")
    assert sorted(p.stem for p in out.glob("*.jsonl")) == ["hazard_events", "structure_telemetry"]
    hazards = rows(out, "hazard_events")
    assert {r["key"] for r in hazards} == {
        drill.sensor_event_id("20260115T180000", f) for f in ("F-065", "F-070", "F-071", "F-097")
    }
    assert {(r["value"]["kind"], r["value"]["severity"]) for r in hazards} == {("SENSOR", "EXPIRED")}
    assert len({r["key"] for r in rows(out, "structure_telemetry")}) == 8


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
    road = [r["value"] for r in rows(out, "hazard_events") if r["key"] == drill.event_id(drill.ROAD, START)]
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


# ---------------------------------------------------------------------------------------------- dispatch-driven crews

from scripts.lightning_client import LightningError, TableNotFound  # noqa: E402
from scripts.producer import JsonlSink  # noqa: E402

FACILITIES = drill.load_facilities()
TARGET = drill.high_facilities(FACILITIES, drill.QUAKES[0])[0]
NEAREST = sorted(
    drill.build_crews(FACILITIES, 42),
    key=lambda c: drill.haversine_km(c["lat"], c["lon"], TARGET["lat"], TARGET["lon"]),
)


def card(dispatch_id, crew_id, option_n=1, status="OFFERED", at_s=270, superseded_by=None, facility=TARGET):
    return dict(
        dispatch_id=dispatch_id,
        facility_id=facility["facility_id"],
        event_id=QUAKE_1,
        option_n=option_n,
        crew_id=crew_id,
        status=status,
        is_drill=True,
        source="SIMULATED",
        recommended_at=START + timedelta(seconds=at_s),
        superseded_by=superseded_by,
    )


class FakeSource:
    """versions: (visible_at_s, row); poll shows every version visible by drill time `now`, as Lightning may."""

    def __init__(self, versions, fail_once=False):
        self.versions, self.fail_once = versions, fail_once

    def poll(self, now):
        if self.fail_once:
            self.fail_once = False
            raise LightningError("boom")
        t = (now - START).total_seconds()
        latest = {}
        for visible, row in self.versions:  # later versions of a dispatch_id replace earlier ones
            if visible <= t:
                latest[row["dispatch_id"]] = row
        return list(latest.values())


def drive(tmp_path, source, wall=None, minutes=40, wall_scale=1):
    crews = drill.build_crews(FACILITIES, 42)
    driver = drill.CrewDriver(source, crews, FACILITIES, START, 42, wall=wall or (lambda: 0.0))
    if wall is None:
        driver.wall = lambda: driver.t_s * wall_scale  # scale 1 is --speed 1
    events = drill.build_events(START, 42, minutes, facilities=FACILITIES)
    sink = JsonlSink(tmp_path / "live")  # validates every value against the Avro schemas
    drill.stream(sink, events, START, 1.0, 0.0, True, driver)
    sink.close()
    return tmp_path / "live"


def moves(out, crew_id):
    crew = [(seconds(r["value"]["as_of"]), r["value"]) for r in rows(out, "crews") if r["key"] == crew_id]
    telemetry = rows(out, "crew_telemetry") if (out / "crew_telemetry.jsonl").exists() else []
    tele = [seconds(r["value"]["ts"]) for r in telemetry if r["key"] == crew_id]
    return crew[1:], tele  # drop the T0 seed record


def test_crews_wait_for_a_card_then_go(tmp_path):
    x = NEAREST[0]["crew_id"]
    out = drive(tmp_path, FakeSource([(270, card("A", x))]), wall=lambda: 0.0)
    crew, tele = moves(out, x)
    assert crew[0][0] >= 270 and crew[0][1]["status"] == "EN_ROUTE"
    assert crew[0][1]["assigned_facility_id"] == TARGET["facility_id"]
    assert tele and min(tele) > crew[0][0]
    assert crew[-1][1]["status"] == "ON_SITE"
    others = {r["key"] for r in rows(out, "crews")[20:]} | {r["key"] for r in rows(out, "crew_telemetry")}
    assert others == {x}


def test_busy_first_option_falls_to_second(tmp_path):
    x, y = NEAREST[0]["crew_id"], NEAREST[1]["crew_id"]
    other = next(f for f in drill.high_facilities(FACILITIES, drill.QUAKES[0]) if f is not TARGET)
    versions = [
        (270, card("B", x, facility=other)),
        (280, card("A1", x, 1, at_s=280)),
        (280, card("A2", y, 2, at_s=280)),
    ]
    out = drive(tmp_path, FakeSource(versions), wall=lambda: 0.0)
    assert moves(out, x)[0][0][1]["assigned_facility_id"] == other["facility_id"]
    assert moves(out, y)[0][0][1]["assigned_facility_id"] == TARGET["facility_id"]


def test_superseded_card_releases_crew_and_follows_the_new_one(tmp_path):
    x, y = NEAREST[0]["crew_id"], NEAREST[1]["crew_id"]
    versions = [
        (270, card("A", x)),
        (360, card("A", x, status="SUPERSEDED", superseded_by="B")),
        (360, card("B", y, at_s=360)),
    ]
    out = drive(tmp_path, FakeSource(versions), wall=lambda: 0.0)
    xs, x_tele = moves(out, x)
    assert [(t, v["status"]) for t, v in xs] == [(270, "EN_ROUTE"), (360, "AVAILABLE")]
    assert max(x_tele) < 360
    ys, _ = moves(out, y)
    assert (ys[0][0], ys[0][1]["status"]) == (360, "EN_ROUTE")


def test_stale_card_from_an_earlier_run_is_ignored(tmp_path):
    x = NEAREST[0]["crew_id"]
    out = drive(tmp_path, FakeSource([(0, card("OLD", x, at_s=-3600))]), wall=lambda: 0.0)
    assert moves(out, x) == ([], [])


def test_card_re_stamped_by_a_restarted_insert_is_still_judged_by_flagged_at(tmp_path):
    x = NEAREST[0]["crew_id"]
    replayed = {**card("OLD", x, at_s=270), "flagged_at": START - timedelta(hours=1)}
    out = drive(tmp_path, FakeSource([(0, replayed)]), wall=lambda: 0.0)
    assert moves(out, x) == ([], [])


def test_fallback_after_the_wall_clock_grace_matches_the_precomputed_pick(tmp_path):
    out = drive(tmp_path, FakeSource([]))
    en_route = [
        (seconds(r["value"]["as_of"]), r["key"]) for r in rows(out, "crews") if r["value"]["status"] == "EN_ROUTE"
    ]
    offline = run(tmp_path, "--auto-accept")
    expected = [r["key"] for r in rows(offline, "crews") if r["value"]["status"] == "EN_ROUTE"]
    assert [t for t, _ in en_route] == [420, 840]  # quake + 240 s wall (speed 1), on the next tick
    assert [k for _, k in en_route] == expected


def test_no_fallback_inside_the_grace(tmp_path):
    out = drive(tmp_path, FakeSource([]), wall=lambda: 0.0)  # wall time never advances
    assert not [r for r in rows(out, "crews") if r["value"]["status"] != "AVAILABLE"]


def test_a_failed_poll_does_not_stop_the_drill_or_release_crews(tmp_path):
    x = NEAREST[0]["crew_id"]
    out = drive(tmp_path, FakeSource([(270, card("A", x))], fail_once=True), wall=lambda: 0.0)
    assert moves(out, x)[0][-1][1]["status"] == "ON_SITE"


def test_failed_probe_means_no_dispatch_source(monkeypatch):
    from scripts import lightning_client, setup_rtce

    monkeypatch.setattr(setup_rtce, "_find_credentials_file", lambda: Path("credentials.env"))
    monkeypatch.setattr(
        setup_rtce, "_load_env_file", lambda p: {setup_rtce._CRED_KEY: "k", setup_rtce._CRED_SECRET: "s"}
    )
    monkeypatch.setattr(setup_rtce, "core_infra", lambda p: dict(region="r", env_id="e", cluster_id="c"))

    def missing(self, sql, max_rows=200):
        raise TableNotFound("no dispatches")

    monkeypatch.setattr(lightning_client.LightningClient, "query", missing)
    assert drill._live_dispatch_source() is None


def test_missing_credentials_mean_no_dispatch_source(monkeypatch):
    from scripts import setup_rtce

    def no_file():
        raise FileNotFoundError("credentials.env")

    monkeypatch.setattr(setup_rtce, "_find_credentials_file", no_file)
    assert drill._live_dispatch_source() is None


# ---------------------------------------------------------------------------------------------- hardening


def test_malformed_cards_are_skipped_with_a_warning_and_the_drill_streams_on(tmp_path, caplog):
    x = NEAREST[0]["crew_id"]
    bad = [
        {**card("NULL-OPT", NEAREST[1]["crew_id"]), "option_n": None},
        {k: v for k, v in card("NO-STATUS", NEAREST[2]["crew_id"]).items() if k != "status"},
        {k: v for k, v in card("NO-EVENT", NEAREST[3]["crew_id"]).items() if k != "event_id"},
    ]
    versions = [(270, r) for r in bad] + [(270, card("GOOD", x))]
    with caplog.at_level("WARNING"):
        out = drive(tmp_path, FakeSource(versions), wall=lambda: 0.0)
    assert moves(out, x)[0][-1][1]["status"] == "ON_SITE"
    started = {r["key"] for r in rows(out, "crews")[20:]}
    assert started == {x}
    for dispatch_id in ("NULL-OPT", "NO-STATUS", "NO-EVENT"):
        assert sum(dispatch_id in m for m in caplog.messages) == 1  # once per dispatch_id, not once per tick


def test_poll_raising_an_unexpected_error_keeps_the_drill_going(tmp_path, caplog):
    class Exploding(FakeSource):
        def poll(self, now):
            if (now - START).total_seconds() == 100:
                raise KeyError("surprise")
            return super().poll(now)

    x = NEAREST[0]["crew_id"]
    with caplog.at_level("WARNING"):
        out = drive(tmp_path, Exploding([(270, card("A", x))]), wall=lambda: 0.0)
    assert moves(out, x)[0][-1][1]["status"] == "ON_SITE"
    assert any("poll failed" in m for m in caplog.messages)


def test_dropped_timestamps_are_logged_with_raw_value_and_run_start(tmp_path, caplog):
    x = NEAREST[0]["crew_id"]
    versions = [
        (0, card("OLD", x, at_s=-3600)),
        (0, {**card("JUNK", x), "recommended_at": "not-a-time"}),
    ]
    with caplog.at_level("WARNING"):
        drive(tmp_path, FakeSource(versions), wall=lambda: 0.0, minutes=2)
    old = [m for m in caplog.messages if "OLD" in m]
    junk = [m for m in caplog.messages if "JUNK" in m]
    assert len(old) == 1 and len(junk) == 1
    assert START.isoformat() in old[0] and "17, 0" in old[0]
    assert "not-a-time" in junk[0] and START.isoformat() in junk[0]


def test_driver_set_to_a_resumed_tick_emits_nothing_earlier(tmp_path):
    # Direct driver test: main()'s --resume needs a prior drill.start marker and a wall-clock offset.
    x = NEAREST[0]["crew_id"]
    driver = drill.CrewDriver(
        FakeSource([(0, card("A", x, at_s=10))]), drill.build_crews(FACILITIES, 42), FACILITIES, START, 42
    )
    driver.t_s = 300
    events = driver.advance(START + timedelta(seconds=330))
    assert events and min(e[0] for e in events) >= START + timedelta(seconds=305)


class CollectingSink:
    def __init__(self):
        self.published = []

    def publish(self, topic, key, value):
        self.published.append((topic, key, value))

    def flush(self):
        pass

    def close(self):
        pass


@pytest.fixture
def live_main(tmp_path, monkeypatch):
    """main() as a cloud run: Kafka, credentials, state dir and sleeping are all faked."""
    import scripts.producer
    import scripts.terraform

    sink = CollectingSink()
    monkeypatch.setattr(scripts.producer, "KafkaSink", lambda creds: sink)
    monkeypatch.setattr(drill.local_kafka, "resolve_credentials", lambda local=False: {})
    monkeypatch.delenv(drill.local_kafka.ENV_VAR, raising=False)
    monkeypatch.setattr(scripts.terraform, "get_project_root", lambda: tmp_path)
    monkeypatch.setattr(drill.time, "sleep", lambda s: None)
    return sink


LIVE_ARGS = ["--drill", "--auto-accept", "--duration-min", "12", "--speed", "1000000", "--seed", "42", "--now", NOW]


def en_route(sink):
    return [(k, v) for t, k, v in sink.published if t == "crews" and v and v["status"] == "EN_ROUTE"]


def test_live_main_moves_crews_only_per_the_card(live_main, monkeypatch):
    x = NEAREST[0]["crew_id"]
    monkeypatch.setattr(drill, "_live_dispatch_source", lambda: FakeSource([(270, card("A", x))]))
    assert drill.main(LIVE_ARGS) == 0
    sent = en_route(live_main)
    assert {k for k, _ in sent} == {x}
    assert [seconds(v["as_of"].isoformat()) for _, v in sent] == [270]  # none at the precomputed 240 / 660


def test_live_main_without_a_source_uses_the_precomputed_rule(live_main, monkeypatch):
    monkeypatch.setattr(drill, "_live_dispatch_source", lambda: None)
    assert drill.main(LIVE_ARGS) == 0
    assert [seconds(v["as_of"].isoformat()) for _, v in en_route(live_main)] == [240, 660]


def last_by_crew(out):
    latest = {}
    for r in rows(out, "crews")[20:]:
        latest[r["key"]] = r["value"]
    return latest


def fallback_pick():
    crews = drill.build_crews(FACILITIES, 42)
    crew, target = drill._pick_response(crews, FACILITIES, drill.QUAKES[0])
    other = next(
        c
        for c in sorted(crews, key=lambda c: drill.haversine_km(c["lat"], c["lon"], target["lat"], target["lon"]))
        if c is not crew
    )
    return crew["crew_id"], other["crew_id"], target


def test_late_card_for_another_crew_releases_the_fallback_crew(tmp_path):
    fb, other, target = fallback_pick()
    # Wall runs 10x drill time, so the 240 s grace passes (tick 205) before the card appears at 215 s, while the
    # fallback crew is still driving.
    out = drive(tmp_path, FakeSource([(215, card("A", other, facility=target, at_s=215))]), minutes=8, wall_scale=10)
    latest = last_by_crew(out)
    assigned = [c for c, v in latest.items() if v["assigned_facility_id"] == target["facility_id"]]
    assert assigned == [other]
    assert latest[fb]["status"] == "AVAILABLE"
    fb_records = [v["status"] for r in rows(out, "crews")[20:] if r["key"] == fb for v in [r["value"]]]
    assert fb_records[0] == "EN_ROUTE"


def test_late_card_naming_the_fallback_crew_adopts_it(tmp_path):
    fb, _, target = fallback_pick()
    out = drive(tmp_path, FakeSource([(215, card("A", fb, facility=target, at_s=215))]), minutes=8, wall_scale=10)
    statuses = [r["value"]["status"] for r in rows(out, "crews")[20:] if r["key"] == fb]
    assert "AVAILABLE" not in statuses and statuses[0] == "EN_ROUTE"
    assert {k for k, v in last_by_crew(out).items() if v["assigned_facility_id"] == target["facility_id"]} == {fb}


def test_an_arrived_fallback_crew_is_not_released_by_a_late_card(tmp_path):
    fb, other, target = fallback_pick()
    out = drive(tmp_path, FakeSource([(290, card("A", other, facility=target, at_s=290))]), minutes=8, wall_scale=10)
    assert last_by_crew(out)[fb]["status"] == "ON_SITE"  # it reached the site at 230 s, before the card


def test_a_card_for_quake_one_does_not_stop_quake_twos_fallback(tmp_path):
    x = NEAREST[0]["crew_id"]
    out = drive(tmp_path, FakeSource([(270, card("A", x))]), minutes=15)
    sent = [
        (seconds(r["value"]["as_of"]), r["key"]) for r in rows(out, "crews")[20:] if r["value"]["status"] == "EN_ROUTE"
    ]
    assert [k for t, k in sent if t < 600] == [x]
    assert [t for t, k in sent if t >= 600] == [840]


def test_a_non_drill_card_is_ignored(tmp_path):
    x = NEAREST[0]["crew_id"]
    out = drive(tmp_path, FakeSource([(0, {**card("REAL", x), "is_drill": False})]), wall=lambda: 0.0, minutes=8)
    assert moves(out, x) == ([], [])


def test_unreadable_infra_means_no_source_and_never_prompts(monkeypatch):
    from scripts import setup_rtce

    def no_input(*a, **k):
        raise AssertionError("input() must not be called")

    monkeypatch.setattr("builtins.input", no_input)
    monkeypatch.setattr(setup_rtce, "_find_credentials_file", lambda: Path("credentials.env"))
    monkeypatch.setattr(
        setup_rtce, "_load_env_file", lambda p: {setup_rtce._CRED_KEY: "k", setup_rtce._CRED_SECRET: "s"}
    )
    monkeypatch.setattr(setup_rtce, "core_infra", lambda p: None)
    assert drill._live_dispatch_source() is None
