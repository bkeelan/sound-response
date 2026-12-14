"""E1-4: no facility flips risk more than once per event while the event is active."""

from datetime import timedelta
from itertools import pairwise

from scripts import drill
from scripts.exposure import SENSOR_WINDOW_MIN, haversine_km, quake_exposure, sensor_exposure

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


RUN = "r1"
QUAKE_ID = f"DRILL-QUAKE-1-{RUN}"
QUAKE_AT = timedelta(minutes=3)


def cards(facility, distance_km, magnitude, sensor_at=None, sensor_is_drill=True, sensor_ended=False):
    """A small mirror of sql/31 + 32 + 43 for one facility under one quake: its risk and the cards keyed
    facility>top_event. `sensor_at` is the SENSOR row's occurred_at as an offset on the drill clock."""
    if magnitude is None:
        return "OK", []  # a quake with no magnitude has no radius, so no pair exists to raise
    live = (
        sensor_at is not None
        and not sensor_ended
        and sensor_is_drill
        and -timedelta(minutes=SENSOR_WINDOW_MIN[0]) <= sensor_at - QUAKE_AT <= timedelta(minutes=SENSOR_WINDOW_MIN[1])
    )
    exposure = quake_exposure(distance_km, magnitude, sensor_live=live)
    risk = quake_risk(exposure, facility["criticality"])
    if sensor_at is not None and not sensor_ended and exposure == "NONE":
        risk = quake_risk(sensor_exposure(), facility["criticality"])  # the SENSOR pair alone, LOW
    return risk, ([f"{facility['facility_id']}>{QUAKE_ID}"] if risk == "HIGH" else [])


BRIDGE = {"facility_id": "F-097", "criticality": 2}


def test_outer_ring_bridge_with_a_live_sensor_in_the_window_drafts_one_card_on_the_quake_key():
    risk, keys = cards(BRIDGE, 26.1, 6.1, sensor_at=QUAKE_AT)
    assert (risk, keys) == ("HIGH", [f"F-097>{QUAKE_ID}"])


def test_a_sensor_expiry_drops_the_bridge_back_to_elevated_but_the_card_stays():
    drafted = set()
    for ended in (False, True):
        risk, keys = cards(BRIDGE, 26.1, 6.1, sensor_at=QUAKE_AT, sensor_ended=ended)
        drafted.update(keys)  # 43 drafts from the first HIGH per key and never retracts it
    assert risk == "WATCH" and drafted == {f"F-097>{QUAKE_ID}"}


def test_outer_ring_bridge_without_a_sensor_is_elevated_with_no_card():
    assert cards(BRIDGE, 26.1, 6.1) == ("WATCH", [])


def test_a_sensor_does_not_raise_a_facility_outside_the_radius():
    """F-041 (31.8 km) is outside the 31.62 km radius: only its own LOW sensor pair applies."""
    assert cards({"facility_id": "F-041", "criticality": 2}, 31.8, 6.1, sensor_at=QUAKE_AT) == ("WATCH", [])


def test_a_quake_without_magnitude_is_never_raised_by_a_sensor():
    assert cards(BRIDGE, 26.1, None, sensor_at=QUAKE_AT) == ("OK", [])


def test_a_sensor_outside_the_window_or_from_another_kind_of_run_does_not_raise():
    before = QUAKE_AT - timedelta(minutes=SENSOR_WINDOW_MIN[0], seconds=1)
    after = QUAKE_AT + timedelta(minutes=SENSOR_WINDOW_MIN[1], seconds=1)
    for at in (before, after):
        assert cards(BRIDGE, 26.1, 6.1, sensor_at=at) == ("WATCH", [])
    edge = QUAKE_AT + timedelta(minutes=SENSOR_WINDOW_MIN[1])
    assert cards(BRIDGE, 26.1, 6.1, sensor_at=edge)[0] == "HIGH"  # BETWEEN is inclusive
    assert cards(BRIDGE, 26.1, 6.1, sensor_at=QUAKE_AT, sensor_is_drill=False) == ("WATCH", [])


def test_default_quake_exposure_ignores_sensors():
    assert quake_exposure(26.1, 6.1) == "LOW"
    assert quake_exposure(26.1, 6.1, sensor_live=True) == "HIGH"
    assert quake_exposure(40.0, 6.1, sensor_live=True) == "NONE"
