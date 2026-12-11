"""data/facilities.csv: shape, fictional-only, and the exposure counts the drill's story depends on."""

import csv
from collections import Counter
from pathlib import Path

from scripts.drill import QUAKES, load_facilities
from scripts.exposure import haversine_km, quake_exposure

CSV = Path(__file__).resolve().parent.parent / "data" / "facilities.csv"
TYPES = {"SUBSTATION", "PUMP_STATION", "DEPOT", "CLINIC", "SCHOOL", "BRIDGE", "SHELTER"}
COUNTIES = {"King", "Pierce", "Thurston", "Kitsap"}
# Public forecast zones checked against api.weather.gov/zones?type=public&area=WA.
ZONES = {"WAZ308", "WAZ309", "WAZ314", "WAZ315", "WAZ316", "WAZ317", "WAZ321", "WAZ323"}


def exposure_by_quake() -> dict[str, list[dict]]:
    facilities = load_facilities()
    result = {}
    for quake in QUAKES:
        for f in facilities:
            d = haversine_km(f["lat"], f["lon"], quake["lat"], quake["lon"])
            f.setdefault("exposure", {})[quake["event_id"]] = quake_exposure(d, quake["magnitude"])
        result[quake["event_id"]] = facilities
    return result


def test_csv_shape():
    with CSV.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    assert list(rows[0]) == [
        "facility_id", "name", "type", "lat", "lon", "nws_zone", "county", "criticality", "occupancy", "is_fictional",
    ]  # fmt: skip
    assert len(rows) == 120
    assert len({r["facility_id"] for r in rows}) == 120
    assert len({r["name"] for r in rows}) == 120
    assert {r["type"] for r in rows} <= TYPES
    assert {r["county"] for r in rows} == COUNTIES
    assert {r["nws_zone"] for r in rows} <= ZONES
    assert {r["criticality"] for r in rows} <= {"1", "2", "3"}
    assert {r["is_fictional"] for r in rows} == {"true"}
    types = Counter(r["type"] for r in rows)
    assert types["BRIDGE"] == 8
    assert types["SHELTER"] == 4
    assert types["DEPOT"] == 4


def test_first_quake_gives_14_facilities_high_exposure():
    # Exposure only. facility_state (sql/32) also makes a LOW exposure on a criticality-1 facility HIGH, so the
    # console shows 23 HIGH at T+3, not 14 (docs/runbook.md, expected state per checkpoint).
    facilities = exposure_by_quake()["DRILL-QUAKE-1"]
    high = [f for f in facilities if f["exposure"]["DRILL-QUAKE-1"] == "HIGH"]
    assert len(high) == 14
    assert sum(f["type"] == "BRIDGE" for f in high) == 3  # the bridges that spike at T+3:00


def test_second_quake_gives_a_critical_clinic_high_exposure():
    facilities = exposure_by_quake()["DRILL-QUAKE-2"]
    high = [f for f in facilities if f["exposure"]["DRILL-QUAKE-2"] == "HIGH"]
    assert 3 <= len(high) <= 6
    assert any(f["type"] == "CLINIC" and f["criticality"] == 1 for f in high)
    # "More" facilities: none of them is already HIGH from the first quake.
    assert all(f["exposure"]["DRILL-QUAKE-1"] != "HIGH" for f in high)
