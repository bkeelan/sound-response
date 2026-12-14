"""E1-4: no facility flips risk more than once per event while the event is active."""

from datetime import timedelta
from itertools import pairwise

from scripts import drill
from scripts.exposure import haversine_km, quake_exposure, sensor_exposure

START = drill.parse_utc("2026-01-15T18:00:00Z")


def quake_risk(exposure: str, criticality: int) -> str:
    """docs/data-model.md risk for a single exposure; swarms (E3) are not modelled."""
    if exposure == "HIGH" or (exposure == "LOW" and criticality == 1):
        return "HIGH"
    return "WATCH" if exposure == "LOW" else "OK"


def test_no_facility_flips_risk_more_than_once_per_event():
    """Replays each QUAKE's hazard rows, as the drill emits them, through the shared exposure rule at every tick.

    Proves: for the drill's actual rows, each facility's per-event risk goes OK -> one level at onset and back to OK
    at the EXPIRED row, never between two non-OK levels or back and forth while the event is active.
    Does not prove: anything about the Flink statements (retraction, late or reordered rows, revised events, the
    ROAD and weather zone path, bridge anomalies). Python has no per-event risk state; this only shows the drill's
    input cannot make the documented rule oscillate.
    """
    facilities = drill.load_facilities()
    hazards: dict[str, list[tuple]] = {}
    for at, topic, key, value in drill.build_events(START, with_road=True):
        if topic == "hazard_events" and value["kind"] == "QUAKE":
            hazards.setdefault(key, []).append((at, value))
    assert set(hazards) == {drill.event_id(q, START) for q in drill.QUAKES}
    for rows in hazards.values():
        rows.sort(key=lambda r: r[0])
        assert rows[-1][1]["severity"] == "EXPIRED"

    ticks = [START + timedelta(seconds=s) for s in range(0, drill.END_S + 1, drill.TICK_S)]
    for event_id, rows in hazards.items():
        for f in facilities:
            history = []
            for tick in ticks:
                seen = [v for at, v in rows if at <= tick]
                if not seen or seen[-1]["severity"] == "EXPIRED":
                    exposure = "NONE"
                else:
                    d = haversine_km(f["lat"], f["lon"], seen[-1]["lat"], seen[-1]["lon"])
                    exposure = quake_exposure(d, seen[-1]["magnitude"])
                history.append(quake_risk(exposure, f["criticality"]))
            where = (event_id, f["facility_id"])
            assert history[-1] == "OK", where
            changes = sum(a != b for a, b in pairwise(history))
            non_ok = {h for h in history if h != "OK"}
            assert len(non_ok) <= 1, (where, non_ok)  # never WATCH <-> HIGH
            assert changes == (2 if non_ok else 0), (where, changes)  # onset once, expiry once


def test_sensor_exposure_is_low_so_a_criticality_2_bridge_is_elevated_with_no_card():
    """Pins the SENSOR branch of sql/31 and the risk CASE of sql/32 together.

    Proves: LOW exposure is WATCH (Elevated) for a criticality-2 bridge, and a card needs HIGH risk, so a sensor alone
    drafts none. Does not prove: the Flink join, or what a quake HIGH on the same bridge does to top_event_id.
    """
    assert sensor_exposure() == "LOW"
    risk = quake_risk(sensor_exposure(), 2)
    assert risk == "WATCH"
    assert quake_risk(sensor_exposure(), 1) == "HIGH"  # the documented criticality-1 hazard
