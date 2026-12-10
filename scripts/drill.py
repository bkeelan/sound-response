"""The scripted earthquake DRILL: seeds the fictional world, then streams the timeline in docs/data-model.md.

Everything is precomputed from (seed, start) into a time-ordered event list, so the same list drives the live
producer, the --dry-run JSONL files, and the golden fixture. Nothing real is touched: every hazard row is
source=SIMULATED, is_drill=true, and the headline starts with "DRILL:".
"""

import argparse
import csv
import json
import logging
import math
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from scripts.exposure import haversine_km, quake_exposure

DEFAULT_SEED = 42
DEFAULT_DURATION_MIN = 40
TICK_S = 5
SHELTER_TICK_S = 15
SOURCE = "SIMULATED"

FACILITIES_CSV = Path(__file__).resolve().parent.parent / "data" / "facilities.csv"

# Epicenters: ~12 km SW of Tacoma and ~8 km NE of Olympia (fictional offsets from the real city centers).
QUAKES = [
    dict(
        event_id="DRILL-QUAKE-1",
        at_s=180,
        magnitude=6.1,
        depth_km=25.0,
        lat=47.1766,
        lon=-122.5566,
        severity="Severe",
        zones=["WAZ316"],
        where="12 km SW of Tacoma",
    ),
    dict(
        event_id="DRILL-QUAKE-2",
        at_s=600,
        magnitude=5.4,
        depth_km=18.0,
        lat=47.0890,
        lon=-122.8260,
        severity="Moderate",
        zones=["WAZ317"],
        where="8 km NE of Olympia",
    ),
]
ROAD = dict(
    event_id="DRILL-ROAD-1",
    at_s=1500,
    lat=47.2050,
    lon=-122.4700,
    severity="Moderate",
    zones=["WAZ316"],
    headline="DRILL: simulated road closure on a crew route between Tacoma and Lakewood",
)
END_S = 40 * 60  # hazards expire here whatever --duration-min says; expires_at is part of the contract
SPIKE_START_S, SPIKE_END_S = 180, 300
S02_ZERO_AT_S = 930  # < 16:00, so "reaches 0 by 16:00" has margin
CREW_SPEED_KPH = 80.0
AUTO_ACCEPT_DELAY_S = 60

SHELTER_CAPACITY = [120, 80, 150, 60]
CREW_TYPES = ["STRUCTURAL", "UTILITY", "MEDICAL", "STRUCTURAL", "UTILITY"]  # 5 per depot, 20 crews


def parse_utc(value: str) -> datetime:
    moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return moment.replace(tzinfo=timezone.utc) if moment.tzinfo is None else moment.astimezone(timezone.utc)


def load_facilities(path: Path | None = None) -> list[dict]:
    with Path(path or FACILITIES_CSV).open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    for row in rows:
        row["lat"], row["lon"] = float(row["lat"]), float(row["lon"])
        row["criticality"], row["occupancy"] = int(row["criticality"]), int(row["occupancy"])
        row["is_fictional"] = row["is_fictional"].strip().lower() == "true"
    return rows


def _bearing(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2, dl = math.radians(lat1), math.radians(lat2), math.radians(lon2 - lon1)
    y = math.sin(dl) * math.cos(p2)
    x = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return (math.degrees(math.atan2(y, x)) + 360) % 360


def _rng(seed: int, *parts) -> random.Random:
    # String seeds hash deterministically; one stream per entity keeps a change to one sensor from shifting the rest.
    return random.Random(":".join(str(p) for p in (seed, *parts)))


def high_facilities(facilities: list[dict], quake: dict) -> list[dict]:
    return [
        f
        for f in facilities
        if quake_exposure(haversine_km(f["lat"], f["lon"], quake["lat"], quake["lon"]), quake["magnitude"]) == "HIGH"
    ]


def facility_record(f: dict, at: datetime) -> dict:
    keys = ("name", "type", "lat", "lon", "nws_zone", "county", "criticality", "occupancy", "is_fictional")
    return {**{k: f[k] for k in keys}, "as_of": at}


def build_crews(facilities: list[dict], seed: int) -> list[dict]:
    depots = sorted((f for f in facilities if f["type"] == "DEPOT"), key=lambda f: f["facility_id"])[:4]
    rng = _rng(seed, "crews")
    crews = []
    for d, depot in enumerate(depots):
        for i, crew_type in enumerate(CREW_TYPES):
            crews.append(
                dict(
                    crew_id=f"C-{d * 5 + i + 1:02d}",
                    type=crew_type,
                    status="AVAILABLE",
                    home_base=depot["name"],
                    lat=round(depot["lat"] + rng.uniform(-0.002, 0.002), 5),
                    lon=round(depot["lon"] + rng.uniform(-0.003, 0.003), 5),
                    assigned_facility_id=None,
                )
            )
    return crews


def crew_record(crew: dict, at: datetime) -> dict:
    keys = ("type", "status", "lat", "lon", "home_base", "assigned_facility_id")
    return {**{k: crew[k] for k in keys}, "as_of": at}


def build_shelters(facilities: list[dict]) -> list[dict]:
    rows = sorted((f for f in facilities if f["type"] == "SHELTER"), key=lambda f: f["facility_id"])
    return [
        dict(shelter_id=f"S-{i + 1:02d}", name=f["name"], lat=f["lat"], lon=f["lon"], capacity=SHELTER_CAPACITY[i])
        for i, f in enumerate(rows[:4])
    ]


def shelter_available(shelter: dict, t_s: int, seed: int, walk: dict) -> int:
    cap = shelter["capacity"]
    start = round(cap * 0.85)
    if shelter["shelter_id"] == "S-02":
        # Fills after the first quake and stays at zero once full: the agents must route around it.
        if t_s <= SPIKE_START_S:
            return start
        if t_s >= S02_ZERO_AT_S:
            return 0
        return round(start * (1 - (t_s - SPIKE_START_S) / (S02_ZERO_AT_S - SPIKE_START_S)))
    rng = walk["rng"][shelter["shelter_id"]]
    value = walk["value"].setdefault(shelter["shelter_id"], start)
    value = min(round(cap * 0.95), max(round(cap * 0.3), value + rng.choice([-1, 0, 0, 1])))
    walk["value"][shelter["shelter_id"]] = value
    return value


def bridge_accel(f: dict, t_s: int, spiked: dict, rng: random.Random) -> tuple[float, float]:
    base = rng.uniform(0.01, 0.03)
    tilt = rng.uniform(0.02, 0.08)
    if f["facility_id"] in spiked and SPIKE_START_S <= t_s <= SPIKE_END_S:
        x = (t_s - SPIKE_START_S) / (SPIKE_END_S - SPIKE_START_S)
        peak = spiked[f["facility_id"]]
        base = min(0.6, 0.25 + (peak - 0.25) * math.exp(-3 * x) + rng.uniform(0, 0.01))  # ends near 0.25, never below
        tilt += base * 4
    return round(base, 4), round(tilt, 4)


def hazard_row(spec: dict, start: datetime, kind: str, expired: bool) -> dict:
    at = start + timedelta(seconds=END_S if expired else spec["at_s"])
    if kind == "QUAKE":
        headline = f"DRILL: M{spec['magnitude']} earthquake {spec['where']} (simulated)"
        extra = dict(magnitude=spec["magnitude"], depth_km=spec["depth_km"])
    else:
        headline = spec["headline"]
        extra = dict(magnitude=None, depth_km=None)
    if expired:
        headline = f"DRILL: ended. {headline.removeprefix('DRILL: ')}"
    return dict(
        occurred_at=at,
        kind=kind,
        source=SOURCE,
        is_drill=True,
        lat=spec["lat"],
        lon=spec["lon"],
        severity="EXPIRED" if expired else spec["severity"],
        nws_zones=spec["zones"],
        headline=headline,
        expires_at=start + timedelta(seconds=END_S),
        **extra,
    )


def _auto_accept(events: list, crews: list[dict], facilities: list[dict], start: datetime, seed: int, limit_s: int):
    """Flip the nearest AVAILABLE crew to EN_ROUTE 60 s after each quake, then drive it to the facility.

    Stands in for the `decisions` consumer until it exists. Targets the most critical HIGH facility, nearest the
    epicenter first.
    """
    for quake in QUAKES:
        targets = sorted(
            high_facilities(facilities, quake),
            key=lambda f: (f["criticality"], haversine_km(f["lat"], f["lon"], quake["lat"], quake["lon"])),
        )
        free = [c for c in crews if c["status"] == "AVAILABLE"]
        if not targets or not free:
            continue
        target = targets[0]
        wanted = {"CLINIC": "MEDICAL", "SUBSTATION": "UTILITY", "PUMP_STATION": "UTILITY"}.get(
            target["type"], "STRUCTURAL"
        )
        crew = min(
            free, key=lambda c: (c["type"] != wanted, haversine_km(c["lat"], c["lon"], target["lat"], target["lon"]))
        )
        t = quake["at_s"] + AUTO_ACCEPT_DELAY_S
        if t > limit_s:
            continue
        crew["status"], crew["assigned_facility_id"] = "EN_ROUTE", target["facility_id"]
        events.append(
            (start + timedelta(seconds=t), "crews", crew["crew_id"], crew_record(crew, start + timedelta(seconds=t)))
        )
        rng = _rng(seed, "crew-telemetry", crew["crew_id"])
        step_km = CREW_SPEED_KPH * TICK_S / 3600
        while t + TICK_S <= limit_s:
            t += TICK_S
            at = start + timedelta(seconds=t)
            remaining = haversine_km(crew["lat"], crew["lon"], target["lat"], target["lon"])
            heading = _bearing(crew["lat"], crew["lon"], target["lat"], target["lon"])
            if remaining <= step_km:
                crew["lat"], crew["lon"], crew["status"] = target["lat"], target["lon"], "ON_SITE"
                events.append((at, "crews", crew["crew_id"], crew_record(crew, at)))
                break
            frac = step_km / remaining
            crew["lat"] += (target["lat"] - crew["lat"]) * frac
            crew["lon"] += (target["lon"] - crew["lon"]) * frac
            events.append(
                (
                    at,
                    "crew_telemetry",
                    crew["crew_id"],
                    dict(
                        ts=at,
                        lat=round(crew["lat"], 5),
                        lon=round(crew["lon"], 5),
                        speed_kph=round(CREW_SPEED_KPH + rng.uniform(-5, 5), 1),
                        heading=round(heading, 1),
                    ),
                )
            )


def seed_events(facilities: list[dict], start: datetime, seed: int) -> list[tuple]:
    """Facilities, 20 crews, and the first shelter versions: the world as it stands at T0."""
    events = [(start, "facilities", f["facility_id"], facility_record(f, start)) for f in facilities]
    events += [(start, "crews", c["crew_id"], crew_record(c, start)) for c in build_crews(facilities, seed)]
    walk = _walk(build_shelters(facilities), seed)
    for s in build_shelters(facilities):
        events.append((start, "shelter_inventory", s["shelter_id"], _shelter_record(s, 0, start, seed, walk)))
    return events


def _walk(shelters: list[dict], seed: int) -> dict:
    return {"rng": {s["shelter_id"]: _rng(seed, "shelter", s["shelter_id"]) for s in shelters}, "value": {}}


def _shelter_record(s: dict, t_s: int, at: datetime, seed: int, walk: dict) -> dict:
    return dict(
        name=s["name"],
        lat=s["lat"],
        lon=s["lon"],
        capacity=s["capacity"],
        available_spaces=shelter_available(s, t_s, seed, walk),
        as_of=at,
    )


def build_events(
    start: datetime,
    seed: int = DEFAULT_SEED,
    duration_min: int = DEFAULT_DURATION_MIN,
    with_road: bool = False,
    auto_accept: bool = False,
    facilities: list[dict] | None = None,
) -> list[tuple[datetime, str, str, dict]]:
    """Every record of the drill as (stream time, topic, key, value), ordered by time (seed records first)."""
    facilities = facilities if facilities is not None else load_facilities()
    limit_s = duration_min * 60
    events = seed_events(facilities, start, seed)
    crews = build_crews(facilities, seed)
    shelters = build_shelters(facilities)
    walk = _walk(shelters, seed)
    for s in shelters:  # advance each walk past the T0 version so seed_events and this loop agree
        shelter_available(s, 0, seed, walk)
    bridges = sorted((f for f in facilities if f["type"] == "BRIDGE"), key=lambda f: f["facility_id"])
    first = QUAKES[0]
    peaks = {
        f["facility_id"]: _rng(seed, "peak", f["facility_id"]).uniform(0.4, 0.6)
        for f in high_facilities(bridges, first)
    }
    sensor_rng = {f["facility_id"]: _rng(seed, "bridge", f["facility_id"]) for f in bridges}

    for t_s in range(0, limit_s + 1, TICK_S):
        at = start + timedelta(seconds=t_s)
        for f in bridges:
            accel, tilt = bridge_accel(f, t_s, peaks, sensor_rng[f["facility_id"]])
            events.append((at, "structure_telemetry", f["facility_id"], dict(ts=at, accel_g=accel, tilt_mrad=tilt)))
        if t_s and t_s % SHELTER_TICK_S == 0:
            for s in shelters:
                events.append((at, "shelter_inventory", s["shelter_id"], _shelter_record(s, t_s, at, seed, walk)))

    specs = [(q, "QUAKE") for q in QUAKES] + ([(ROAD, "ROAD")] if with_road else [])
    for spec, kind in specs:
        if spec["at_s"] <= limit_s:
            events.append(
                (
                    start + timedelta(seconds=spec["at_s"]),
                    "hazard_events",
                    spec["event_id"],
                    hazard_row(spec, start, kind, False),
                )
            )
        if END_S <= limit_s and spec["at_s"] <= limit_s:
            events.append(
                (
                    start + timedelta(seconds=END_S),
                    "hazard_events",
                    spec["event_id"],
                    hazard_row(spec, start, kind, True),
                )
            )
    if auto_accept:
        _auto_accept(events, crews, facilities, start, seed, limit_s)
    events.sort(key=lambda e: e[0])  # stable: seed first, then insertion order within a timestamp
    return events


# ---------------------------------------------------------------------------------------------- state files


def state_dir(dry_run_dir: Path | None) -> Path:
    if dry_run_dir is not None:
        return dry_run_dir
    from scripts.terraform import get_project_root

    return get_project_root() / "tmp"


def write_keys(directory: Path, events: list) -> None:
    keys: dict[str, set] = {}
    for _, topic, key, _ in events:
        keys.setdefault(topic, set()).add(key)
    directory.mkdir(parents=True, exist_ok=True)
    payload = {topic: sorted(values) for topic, values in sorted(keys.items())}
    (directory / "drill.keys").write_text(json.dumps(payload, indent=1), encoding="utf-8")


def reset(sink, directory: Path) -> int:
    path = directory / "drill.keys"
    if not path.exists():
        print("Nothing to reset: no tmp/drill.keys.")
        return 0
    count = 0
    for topic, keys in json.loads(path.read_text(encoding="utf-8")).items():
        for key in keys:
            sink.publish(topic, key, None)
            count += 1
    sink.flush()
    path.unlink()
    marker = directory / "drill.start"
    if marker.exists():
        marker.unlink()
    print(f"DRILL reset: wrote {count} tombstones.")
    return 0


def _catch_up(events: list, start: datetime, elapsed_s: float) -> list:
    """Collapse the events already due to each key's latest, so a resumed drill rejoins the clock without replay."""
    cutoff = start + timedelta(seconds=elapsed_s)
    due = [e for e in events if e[0] <= cutoff]
    latest = {(e[1], e[2]): e for e in due}
    return sorted(latest.values(), key=lambda e: e[0]) + [e for e in events if e[0] > cutoff]


def stream(sink, events: list, start: datetime, speed: float, wall_start: float, dry_run: bool) -> int:
    sent = 0
    for at, topic, key, value in events:
        if not dry_run:
            wait = wall_start + (at - start).total_seconds() / speed - time.time()
            if wait > 0:
                time.sleep(wait)
        sink.publish(topic, key, value)
        sent += 1
    return sent


BANNER = "*** DRILL / SIMULATED: fictional facilities, crews and an invented earthquake. Not a real event. ***"


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="drill", description="Run the scripted earthquake drill. " + BANNER)
    p.add_argument("--drill", action="store_true", help="required: confirms this is the simulated drill")
    p.add_argument("--seed", type=int, default=DEFAULT_SEED)
    p.add_argument("--now", help="ISO UTC start of the drill clock (default: now)")
    p.add_argument("--speed", type=float, default=1.0, help="clock multiplier (60 = a minute per second)")
    p.add_argument("--dry-run", metavar="DIR", help="write one JSONL file per topic into DIR instead of producing")
    p.add_argument("--seed-only", action="store_true", help="write facilities, crews and shelters once, then exit")
    p.add_argument("--reset", action="store_true", help="tombstone every key a drill wrote (tmp/drill.keys)")
    p.add_argument("--resume", action="store_true", help="continue the previous drill on its original clock")
    p.add_argument("--duration-min", type=int, default=DEFAULT_DURATION_MIN)
    p.add_argument("--with-road", action="store_true", help="add the simulated road closure at T+25:00")
    p.add_argument("--auto-accept", action="store_true", help="send the nearest crew EN_ROUTE 60 s after each quake")
    return p


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    print(BANNER)
    if not args.drill:
        print("Refusing to run without --drill. Re-run with: uv run drill --drill", file=sys.stderr)
        return 2
    if args.speed <= 0:
        print("--speed must be greater than 0", file=sys.stderr)
        return 2
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    dry_dir = Path(args.dry_run) if args.dry_run else None
    directory = state_dir(dry_dir)

    if dry_dir is not None:
        from scripts.producer import JsonlSink

        sink = JsonlSink(dry_dir, suffix=".reset" if args.reset else "")
    else:
        from scripts.producer import KafkaSink
        from scripts.terraform import extract_kafka_credentials, get_project_root

        sink = KafkaSink(extract_kafka_credentials("terraform", get_project_root()))
    try:
        if args.reset:
            return reset(sink, directory)

        marker = directory / "drill.start"
        seed, speed = args.seed, args.speed
        start = parse_utc(args.now) if args.now else datetime.now(timezone.utc).replace(microsecond=0)
        wall_start, elapsed = time.time(), 0.0
        if args.resume:
            if not marker.exists():
                print("Nothing to resume: no drill.start marker. Start with: uv run drill --drill", file=sys.stderr)
                return 1
            saved = json.loads(marker.read_text(encoding="utf-8"))
            start, wall_start, speed, seed = (
                parse_utc(saved["start"]),
                saved["wall_start"],
                saved["speed"],
                saved["seed"],
            )
            elapsed = (time.time() - wall_start) * speed

        facilities = load_facilities()
        if args.seed_only:
            events = seed_events(facilities, start, seed)
        else:
            events = build_events(start, seed, args.duration_min, args.with_road, args.auto_accept, facilities)
        write_keys(directory, events)
        if args.resume:
            events = _catch_up(events, start, elapsed)
        elif not args.seed_only:
            directory.mkdir(parents=True, exist_ok=True)
            marker.write_text(
                json.dumps(dict(start=start.isoformat(), wall_start=wall_start, speed=speed, seed=seed)),
                encoding="utf-8",
            )
        sent = stream(sink, events, start, speed, wall_start, dry_dir is not None or args.seed_only)
        sink.flush()
        print(f"DRILL: published {sent} records ({'seed only' if args.seed_only else f'{args.duration_min} min'}).")
        return 0
    except KeyboardInterrupt:
        print("DRILL interrupted; resume with: uv run drill --drill --resume")
        return 130
    finally:
        sink.close()


if __name__ == "__main__":
    sys.exit(main())
