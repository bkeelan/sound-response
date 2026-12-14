"""The scripted earthquake DRILL: seeds the fictional world, then streams the timeline in docs/data-model.md.

Everything is precomputed from (seed, start) into a time-ordered event list, so the same list drives the live
producer, the --dry-run JSONL files, and the golden fixture. Nothing real is touched: every hazard row is
source=SIMULATED, is_drill=true, and the headline starts with "DRILL:".

The one exception is --auto-accept on a live run: crew motion then comes from `CrewDriver`, which follows the
streaming agent's dispatch cards while the drill streams (precomputed crew motion is the fallback).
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

from scripts import local_kafka
from scripts.exposure import haversine_km, quake_exposure

DEFAULT_SEED = 42
DEFAULT_DURATION_MIN = 40
TICK_S = 5
SHELTER_TICK_S = 15
SOURCE = "SIMULATED"

FACILITIES_CSV = Path(__file__).resolve().parent.parent / "data" / "facilities.csv"

# Epicenters: ~12 km SW of Tacoma and ~8 km NE of Olympia (fictional offsets from the real city centers).
# `event_id` is the scenario's name for the hazard; the id on the wire is `event_id(spec, start)`, which adds the run.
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
# The anomaly rule's threshold. The outer-ring bridge spikes under it so only a model of its normal behaviour can
# flag it; the inner bridges spike far above it, where the rule and the model agree.
RULE_ACCEL_G = 0.2
OUTER_SPIKE_FLOOR_G, OUTER_SPIKE_PEAK_G = 0.08, (0.12, 0.15)
S02_ZERO_AT_S = 930  # < 16:00, so "reaches 0 by 16:00" has margin
CREW_SPEED_KPH = 80.0
AUTO_ACCEPT_DELAY_S = 60
# Wall seconds after a quake before a quake with no dispatch card gets the precomputed crew. A card lands about
# 132-180 s after the quake (Lightning commit 60-90 s + agent 12-30 s + the Flink-side wait), so the grace must sit
# above that or the fallback would move a crew no card names.
FALLBACK_AFTER_WALL_S = 240

SHELTER_CAPACITY = [120, 80, 150, 60]
CREW_TYPES = ["STRUCTURAL", "UTILITY", "MEDICAL", "STRUCTURAL", "UTILITY"]  # 5 per depot, 20 crews


def run_id(start: datetime) -> str:
    """The drill's start clock to the second, UTC. Derived from `--now`, so a given start always gives the same id.

    It names a run in event ids and telemetry rows and ends up inside Flink keys that join parts with `>`, `#` and
    `|`, so it must never contain them. Seconds, not minutes: a fast --speed drill finishes in
    under a minute, so two tuning runs can start in the same minute. Two runs started in the same second share an id.
    """
    return start.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%S")


def event_id(spec: dict, start: datetime) -> str:
    """Hazard key for one run. A fixed id would make a second drill on the same environment collide with the first
    run's rows (dispatch cards and exposure are keyed by event id), so each run gets its own set. Keeps the DRILL-
    prefix that marks every simulated id."""
    return f"{spec['event_id']}-{run_id(start)}"


def sensor_event_id(run: str, facility_id: str) -> str:
    """Hazard key of one bridge's sensor anomaly in one run. The drill ends it with an EXPIRED row under this id, and
    the Flink statement that raises the anomaly builds the same string (pinned in tests/test_drill.py); change both
    together."""
    return f"DRILL-SENSOR-{run}-{facility_id}"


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


def outer_ring_bridges(bridges: list[dict], quake: dict) -> list[dict]:
    """Bridges inside the quake's exposure radius but not its High half: the ones that spike under the rule."""
    return [
        f
        for f in bridges
        if quake_exposure(haversine_km(f["lat"], f["lon"], quake["lat"], quake["lon"]), quake["magnitude"]) == "LOW"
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
        if peak < RULE_ACCEL_G:
            # Decays toward a floor above the 0.01-0.03 g baseline; peak plus jitter stays under the rule.
            base = OUTER_SPIKE_FLOOR_G + (peak - OUTER_SPIKE_FLOOR_G) * math.exp(-3 * x) + rng.uniform(0, 0.01)
        else:
            base = min(0.6, 0.25 + (peak - 0.25) * math.exp(-3 * x) + rng.uniform(0, 0.01))  # ends near 0.25
        tilt += base * 4
    return round(base, 4), round(tilt, 4)


def sensor_expiry_row(facility: dict, start: datetime, end_s: int = END_S) -> dict:
    """Ends a bridge's sensor anomaly. The anomaly row itself comes from Flink; the drill only writes the ending, as
    it does for its own hazards, because EXPIRED rows are how a hazard stops driving exposure."""
    at = start + timedelta(seconds=end_s)
    return dict(
        occurred_at=at,
        kind="SENSOR",
        source=SOURCE,
        is_drill=True,
        lat=facility["lat"],
        lon=facility["lon"],
        magnitude=None,
        depth_km=None,
        severity="EXPIRED",
        nws_zones=None,
        headline=f"DRILL: ended. Simulated sensor anomaly at {facility['name']}",
        expires_at=at,
        facility_id=facility["facility_id"],
    )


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
        facility_id=None,
        **extra,
    )


def _pick_response(crews: list[dict], facilities: list[dict], quake: dict) -> tuple[dict, dict] | None:
    """The (crew, facility) the precomputed rule sends after `quake`: nearest type-matched AVAILABLE crew to the most
    critical HIGH facility (nearest the epicenter first). Shared by the offline path and the live fallback so both
    pick the same crew."""
    targets = sorted(
        high_facilities(facilities, quake),
        key=lambda f: (f["criticality"], haversine_km(f["lat"], f["lon"], quake["lat"], quake["lon"])),
    )
    free = [c for c in crews if c["status"] == "AVAILABLE"]
    if not targets or not free:
        return None
    target = targets[0]
    wanted = {"CLINIC": "MEDICAL", "SUBSTATION": "UTILITY", "PUMP_STATION": "UTILITY"}.get(target["type"], "STRUCTURAL")
    crew = min(
        free, key=lambda c: (c["type"] != wanted, haversine_km(c["lat"], c["lon"], target["lat"], target["lon"]))
    )
    return crew, target


def _drive_step(crew: dict, target: dict, rng: random.Random, at: datetime) -> tuple[str, dict]:
    """Move an EN_ROUTE crew one TICK_S toward `target`; returns the (topic, value) to publish.

    Arrival flips the crew to ON_SITE and is published as a crews record; otherwise as telemetry. The rng is drawn
    only for telemetry so the sequence matches however the steps are scheduled.
    """
    step_km = CREW_SPEED_KPH * TICK_S / 3600
    remaining = haversine_km(crew["lat"], crew["lon"], target["lat"], target["lon"])
    heading = _bearing(crew["lat"], crew["lon"], target["lat"], target["lon"])
    if remaining <= step_km:
        crew["lat"], crew["lon"], crew["status"] = target["lat"], target["lon"], "ON_SITE"
        return "crews", crew_record(crew, at)
    frac = step_km / remaining
    crew["lat"] += (target["lat"] - crew["lat"]) * frac
    crew["lon"] += (target["lon"] - crew["lon"]) * frac
    return "crew_telemetry", dict(
        ts=at,
        lat=round(crew["lat"], 5),
        lon=round(crew["lon"], 5),
        speed_kph=round(CREW_SPEED_KPH + rng.uniform(-5, 5), 1),
        heading=round(heading, 1),
    )


def _auto_accept(events: list, crews: list[dict], facilities: list[dict], start: datetime, seed: int, limit_s: int):
    """Precomputed stand-in for the streaming agent: 60 s after each quake the nearest crew drives to the facility.

    Used when no dispatch table can be read (dry-run, --local, table missing); a live run uses CrewDriver so crews
    move only when the agent's dispatch card names them.
    """
    for quake in QUAKES:
        picked = _pick_response(crews, facilities, quake)
        t = quake["at_s"] + AUTO_ACCEPT_DELAY_S
        if picked is None or t > limit_s:
            continue
        crew, target = picked
        crew["status"], crew["assigned_facility_id"] = "EN_ROUTE", target["facility_id"]
        events.append(
            (start + timedelta(seconds=t), "crews", crew["crew_id"], crew_record(crew, start + timedelta(seconds=t)))
        )
        rng = _rng(seed, "crew-telemetry", crew["crew_id"])
        while t + TICK_S <= limit_s:
            t += TICK_S
            at = start + timedelta(seconds=t)
            topic, value = _drive_step(crew, target, rng, at)
            events.append((at, topic, crew["crew_id"], value))
            if topic == "crews":
                break


# ---------------------------------------------------------------------------------------------- dispatch-driven crews

OPEN_STATUSES = ("OFFERED", "ACCEPTED")


def _parse_ts(value) -> datetime | None:
    """Lightning timestamps arrive as ISO-ish strings (naive means UTC); None when unreadable."""
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, (int, float)):
        dt = datetime.fromtimestamp(value / 1000 if value > 1e11 else value, timezone.utc)
    elif isinstance(value, str):
        try:
            dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


class LightningDispatchSource:
    """Reads the `dispatches` Lightning Table; one row per dispatch_id (newest version)."""

    def __init__(self, backend):
        self.backend = backend

    def poll(self, now: datetime) -> list[dict]:
        from scripts.lightning_client import dedupe_latest, select

        rows = self.backend.query(select("dispatches", order_by=("recommended_at", "DESC")))
        # The console reads the upsert key as `key`; accept a `dispatch_id` column too.
        rows = [{**r, "dispatch_id": r.get("dispatch_id") or r.get("key")} for r in rows]
        return dedupe_latest(rows, "dispatch_id", "recommended_at")


def _live_dispatch_source() -> LightningDispatchSource | None:
    """A source for this deployment's dispatches, or None to use the precomputed crews.

    Probes once: the table may not exist until the agent has written a card. Never raises, so a missing credential
    or Lightning hiccup cannot stop the drill from starting.
    """
    from scripts.lightning_client import CachedLightning, LightningClient

    try:
        from scripts import setup_rtce as rtce

        creds_file = rtce._find_credentials_file()
        creds = rtce._load_env_file(creds_file)
        key, secret = creds.get(rtce._CRED_KEY, ""), creds.get(rtce._CRED_SECRET, "")
        if not key or not secret:
            raise RuntimeError(f"no {rtce._CRED_KEY} in credentials.env")
        # core_infra reads terraform state only; _get_infra would input()-prompt and print ids when state is missing.
        infra = rtce.core_infra(creds_file)
        if infra is None:
            raise RuntimeError("terraform/core state not found")
        host = f"https://sql.{infra['region']}.aws.confluent.cloud"  # setup_rtce's MCP url is aws-only too
        client = LightningClient(host, key, secret, infra["env_id"], infra["cluster_id"])
        # ttl: a fast --speed steps many ticks per wall second; one read per few seconds is enough for cards that
        # themselves land only after Flink's once-a-minute commit.
        source = LightningDispatchSource(CachedLightning(client, ttl=5.0))
        source.poll(datetime.now(timezone.utc))
    except Exception as exc:  # any failure (credentials, network, missing table) means no agent to follow
        logging.warning(
            "DRILL: cannot read dispatches (%s); crews follow the precomputed rule (%d s after each quake).",
            exc,
            AUTO_ACCEPT_DELAY_S,
        )
        return None
    return source


class CrewDriver:
    """Moves crews in response to the agent's dispatch cards instead of a precomputed script.

    Stepped once per TICK_S of drill time by `stream`, so motion follows the drill clock (seed + stream time only,
    never wall time) except the fallback grace, which is wall time because agent and Lightning latency are wall time.
    """

    def __init__(self, source, crews, facilities, start, seed, wall=time.time, fallback_after_wall_s=None):
        self.source, self.crews, self.start = source, {c["crew_id"]: c for c in crews}, start
        self.facilities = {f["facility_id"]: f for f in facilities}
        self.facility_list = facilities
        self.rngs = {cid: _rng(seed, "crew-telemetry", cid) for cid in self.crews}
        self.wall = wall
        self.grace = FALLBACK_AFTER_WALL_S if fallback_after_wall_s is None else fallback_after_wall_s
        self.t_s = -TICK_S  # last stepped tick; the next is 0
        self.targets: dict[str, dict] = {}  # crew_id -> facility being driven to
        self.cards: dict[str, str] = {}  # crew_id -> dispatch_id that sent it (absent for fallback sends)
        self.quake_wall: dict[str, float] = {}  # event_id -> wall time the quake was published
        self.fallen_back: set[str] = set()
        self.fallback: dict[str, str] = {}  # crew_id -> event_id of a crew sent without a card
        self.events_with_cards: set[str] = set()
        self.last_rows: list[dict] = []
        self.warned: set = set()

    def _warn_once(self, key, message, *args) -> None:
        if key not in self.warned:
            self.warned.add(key)
            logging.warning(message, *args)

    def observe(self, topic: str, key: str) -> None:
        if topic == "hazard_events" and key not in self.quake_wall:  # the later EXPIRED row shares the key
            self.quake_wall[key] = self.wall()

    def advance(self, at: datetime) -> list[tuple]:
        """Events for every tick boundary up to `at`, in time order."""
        events: list[tuple] = []
        at_s = (at - self.start).total_seconds()
        while self.t_s + TICK_S <= at_s:
            self.t_s += TICK_S
            events += self._step(self.t_s)
        return events

    def _cards(self, now: datetime) -> dict[str, dict]:
        """dispatch_id -> latest valid card. Keeps the previous poll on error so a Lightning hiccup releases no crew."""
        try:
            rows = self.source.poll(now)
        except Exception as exc:  # LightningError or anything a source raises: card data must never kill the drill
            self._warn_once("poll", "DRILL: dispatch poll failed (%s); keeping the last cards.", exc)
            rows = self.last_rows
        self.last_rows = rows
        cards = {}
        for r in rows:
            card_id = r.get("dispatch_id") if isinstance(r, dict) else None
            try:
                card = self._valid_card(r)
            except Exception as exc:  # a malformed row is skipped, never fatal
                self._warn_once(("bad", card_id), "DRILL: dispatch %s skipped (%s)", card_id, exc)
                continue
            if card:
                cards[card["dispatch_id"]] = card
        return cards

    def _valid_card(self, r: dict) -> dict | None:
        """The card with a parsed `_at`, None when filtered; raises on a shape that would break sorting later."""
        card_id = r.get("dispatch_id")
        if not isinstance(card_id, str):
            raise ValueError("no dispatch_id")
        for column, kind in (("status", str), ("event_id", str), ("facility_id", str), ("crew_id", str)):
            if not isinstance(r.get(column), kind):
                raise ValueError(f"{column} missing or not {kind.__name__}")
        if not isinstance(r.get("option_n"), int) or isinstance(r.get("option_n"), bool):
            raise ValueError("option_n missing or not an integer")
        if not r.get("is_drill"):
            return None
        # flagged_at (when the facility turned HIGH) is the run-relative time: recommended_at is when the agent's
        # reply was written, so a restarted dispatch INSERT would re-stamp an earlier run's cards as new. Rows from
        # before flagged_at existed carry only recommended_at.
        stamp = "flagged_at" if r.get("flagged_at") is not None else "recommended_at"
        at = _parse_ts(r.get(stamp))
        # The raw value and run start are logged so a timezone mismatch (naive local time vs UTC) shows in the log.
        if at is None:
            self._warn_once(
                ("ts", card_id),
                "DRILL: dispatch %s dropped: unparseable %s %r (run start %s)",
                card_id,
                stamp,
                r.get(stamp),
                self.start.isoformat(),
            )
            return None
        # Event ids carry the run, but a rerun with the same --now second reuses them, so cards from an earlier run
        # can still match; drop anything older than this run. Filtered here, not in SQL: Lightning's
        # TIMESTAMP-vs-string comparison is unverified.
        if at < self.start:
            self._warn_once(
                ("ts", card_id),
                "DRILL: dispatch %s dropped: %s %r is before run start %s",
                card_id,
                stamp,
                r.get(stamp),
                self.start.isoformat(),
            )
            return None
        if r["crew_id"] not in self.crews or r["facility_id"] not in self.facilities:
            self._warn_once(card_id, "DRILL: dispatch %s names an unknown crew or facility", card_id)
            return None
        return {**r, "_at": at}

    def _current(self, cards: dict[str, dict]) -> dict[str, list[dict]]:
        """facility_id -> open cards of that facility's newest event, preferred option first."""
        newest: dict[str, dict] = {}
        for c in cards.values():
            f = c["facility_id"]
            if c["status"] in OPEN_STATUSES and (f not in newest or c["_at"] > newest[f]["_at"]):
                newest[f] = c
        return {
            f: sorted(
                (
                    c
                    for c in cards.values()
                    if c["facility_id"] == f and c["status"] in OPEN_STATUSES and c["event_id"] == top["event_id"]
                ),
                key=lambda c: (c["option_n"], -c["_at"].timestamp()),
            )
            for f, top in newest.items()
        }

    def _send(self, crew: dict, facility_id: str, card_id: str | None, t_s: int) -> tuple:
        at = self.start + timedelta(seconds=t_s)
        crew["status"], crew["assigned_facility_id"] = "EN_ROUTE", facility_id
        self.targets[crew["crew_id"]] = self.facilities[facility_id]
        if card_id:
            self.cards[crew["crew_id"]] = card_id
        return at, "crews", crew["crew_id"], crew_record(crew, at)

    def _step(self, t_s: int) -> list[tuple]:
        at = self.start + timedelta(seconds=t_s)
        events: list[tuple] = []
        cards = self._cards(at)
        self.events_with_cards |= {c["event_id"] for c in cards.values()}
        current = self._current(cards)
        open_ids = {c["dispatch_id"] for group in current.values() for c in group}

        # Release a crew whose card was superseded or is no longer the facility's current card, unless it has arrived.
        for cid, card_id in list(self.cards.items()):
            crew = self.crews[cid]
            if crew["status"] == "EN_ROUTE" and card_id not in open_ids:
                crew["status"], crew["assigned_facility_id"] = "AVAILABLE", None
                del self.cards[cid], self.targets[cid]
                events.append((at, "crews", cid, crew_record(crew, at)))

        # Once the agent has cards for a quake, a fallback crew must be one a card names; otherwise two crews would
        # head to one facility and one of them would be named by no card.
        for cid, eid in list(self.fallback.items()):
            crew = self.crews[cid]
            if eid not in self.events_with_cards:
                continue
            del self.fallback[cid]
            if crew["status"] != "EN_ROUTE":
                continue  # already on site: leave it, it did the work
            named = next(
                (
                    c
                    for c in current.get(crew["assigned_facility_id"], [])
                    if c["crew_id"] == cid and c["event_id"] == eid
                ),
                None,
            )
            if named:
                self.cards[cid] = named["dispatch_id"]
            else:
                crew["status"], crew["assigned_facility_id"] = "AVAILABLE", None
                del self.targets[cid]
                events.append((at, "crews", cid, crew_record(crew, at)))

        for cid, crew in self.crews.items():
            if crew["status"] == "EN_ROUTE" and cid in self.targets:
                topic, value = _drive_step(crew, self.targets[cid], self.rngs[cid], at)
                events.append((at, topic, cid, value))

        for facility_id, group in current.items():
            if any(self.cards.get(c["crew_id"]) == c["dispatch_id"] for c in group):
                continue
            for card in group:
                crew = self.crews[card["crew_id"]]
                if crew["status"] == "AVAILABLE":
                    events.append(self._send(crew, facility_id, card["dispatch_id"], t_s))
                    break
            else:
                self._warn_once(("busy", facility_id), "DRILL: every crew named for %s is busy", facility_id)

        # Fallback per quake: no card for that quake's event yet, so the agent is off or slow. Wall time because the
        # agent and Lightning's once-a-minute commit are wall latency; a card for quake 1 says nothing about quake 2.
        for quake in QUAKES:
            eid = event_id(quake, self.start)
            if (
                eid in self.quake_wall
                and eid not in self.events_with_cards
                and eid not in self.fallen_back
                and self.wall() - self.quake_wall[eid] >= self.grace
            ):
                self.fallen_back.add(eid)
                picked = _pick_response(list(self.crews.values()), self.facility_list, quake)
                if picked:
                    events.append(self._send(picked[0], picked[1]["facility_id"], None, t_s))
                    self.fallback[picked[0]["crew_id"]] = eid
        return events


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
    sensor_only: bool = False,
) -> list[tuple[datetime, str, str, dict]]:
    """Every record of the drill as (stream time, topic, key, value), ordered by time (seed records first).

    `sensor_only` keeps the bridge telemetry and the sensor expiry rows, so the sensor path can be iterated without the
    rest of the drill. The expiry rows stay because Flink writes the anomaly's start row and `--reset` cannot clear
    Flink-written keys, so without them a sensor-only run would leave a bridge flagged."""
    facilities = facilities if facilities is not None else load_facilities()
    limit_s = duration_min * 60
    events = [] if sensor_only else seed_events(facilities, start, seed)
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
    outer = outer_ring_bridges(bridges, first)
    peaks |= {f["facility_id"]: _rng(seed, "peak", f["facility_id"]).uniform(*OUTER_SPIKE_PEAK_G) for f in outer}
    run = run_id(start)
    sensor_rng = {f["facility_id"]: _rng(seed, "bridge", f["facility_id"]) for f in bridges}

    for t_s in range(0, limit_s + 1, TICK_S):
        at = start + timedelta(seconds=t_s)
        for f in bridges:
            accel, tilt = bridge_accel(f, t_s, peaks, sensor_rng[f["facility_id"]])
            reading = dict(ts=at, accel_g=accel, tilt_mrad=tilt, source=SOURCE, is_drill=True, run_id=run)
            events.append((at, "structure_telemetry", f["facility_id"], reading))
        if t_s and t_s % SHELTER_TICK_S == 0 and not sensor_only:
            for s in shelters:
                events.append((at, "shelter_inventory", s["shelter_id"], _shelter_record(s, t_s, at, seed, walk)))

    specs = [] if sensor_only else [(q, "QUAKE") for q in QUAKES] + ([(ROAD, "ROAD")] if with_road else [])
    for spec, kind in specs:
        if spec["at_s"] <= limit_s:
            events.append(
                (
                    start + timedelta(seconds=spec["at_s"]),
                    "hazard_events",
                    event_id(spec, start),
                    hazard_row(spec, start, kind, False),
                )
            )
        if END_S <= limit_s and spec["at_s"] <= limit_s:
            events.append(
                (
                    start + timedelta(seconds=END_S),
                    "hazard_events",
                    event_id(spec, start),
                    hazard_row(spec, start, kind, True),
                )
            )
    # A sensor-only run shorter than the drill still ends its anomalies, at its own end: Flink writes the start row
    # and --reset cannot clear Flink-written keys, so skipping the ending would leave a bridge flagged.
    sensor_end_s = min(END_S, limit_s) if sensor_only else END_S
    if sensor_end_s <= limit_s:
        for f in bridges:
            if f["facility_id"] in peaks:
                events.append(
                    (
                        start + timedelta(seconds=sensor_end_s),
                        "hazard_events",
                        sensor_event_id(run, f["facility_id"]),
                        sensor_expiry_row(f, start, sensor_end_s),
                    )
                )
    if auto_accept and not sensor_only:
        _auto_accept(events, crews, facilities, start, seed, limit_s)
    events.sort(key=lambda e: e[0])  # stable: seed first, then insertion order within a timestamp
    return events


# ---------------------------------------------------------------------------------------------- state files


def state_dir(dry_run_dir: Path | None) -> Path:
    if dry_run_dir is not None:
        return dry_run_dir
    from scripts.terraform import get_project_root

    return get_project_root() / "tmp"


def write_keys(directory: Path, events: list, extra: dict[str, list[str]] | None = None) -> None:
    """Record every key this run writes so --reset can tombstone it. Merges into the existing file: run ids make each
    run's hazard keys distinct, so overwriting would leave an earlier run's rows (and a full run's, after a
    --sensor-only run) beyond --reset's reach."""
    keys: dict[str, set] = {topic: set(values) for topic, values in (extra or {}).items()}
    for _, topic, key, _ in events:
        keys.setdefault(topic, set()).add(key)
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "drill.keys"
    previous: dict[str, list[str]] = {}
    if path.exists():
        try:
            previous = json.loads(path.read_text(encoding="utf-8"))
        except ValueError:
            previous = {}  # a torn file from an interrupted run: this run's keys are still recorded
    payload = {}
    for topic in sorted({*previous, *keys}):
        old = previous.get(topic, [])
        payload[topic] = [*old, *sorted(keys.get(topic, set()) - set(old))]
    path.write_text(json.dumps(payload, indent=1), encoding="utf-8")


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


def stream(sink, events: list, start: datetime, speed: float, wall_start: float, dry_run: bool, driver=None) -> int:
    """Publish events on the drill clock. A CrewDriver adds crew events between them, so crews react to dispatch
    cards read while the drill runs; a resumed run restarts the driver from the seed positions."""
    sent = 0
    for at, topic, key, value in events:
        if not dry_run:
            wait = wall_start + (at - start).total_seconds() / speed - time.time()
            if wait > 0:
                time.sleep(wait)
        if driver is not None:
            for _, d_topic, d_key, d_value in driver.advance(at):
                sink.publish(d_topic, d_key, d_value)
                sent += 1
        sink.publish(topic, key, value)
        sent += 1
        if driver is not None:
            driver.observe(topic, key)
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
    local_kafka.add_local_argument(p)
    p.add_argument("--duration-min", type=int, default=DEFAULT_DURATION_MIN)
    p.add_argument(
        "--sensor-only",
        action="store_true",
        help="write only structure_telemetry and the sensor expiry rows (no quakes, crews or shelters)",
    )
    p.add_argument("--with-road", action="store_true", help="add the simulated road closure at T+25:00")
    p.add_argument(
        "--auto-accept",
        action="store_true",
        help="send crews EN_ROUTE as the agent's dispatch cards name them (reads the dispatches table; falls back "
        f"to the nearest crew {AUTO_ACCEPT_DELAY_S} s after each quake when the table cannot be read, in dry-run "
        f"and with --local; a quake still without a card after {FALLBACK_AFTER_WALL_S} wall s gets the nearest crew)",
    )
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

        sink = KafkaSink(local_kafka.resolve_credentials(args.local))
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
        # A dispatch source exists only on a live cloud run; everywhere else the precomputed rule stands in.
        live = args.auto_accept and not (
            dry_dir or args.seed_only or args.sensor_only or local_kafka.enabled(args.local)
        )
        source = _live_dispatch_source() if live else None
        crews = build_crews(facilities, seed)
        driver = CrewDriver(source, crews, facilities, start, seed) if source else None
        if args.seed_only:
            events = seed_events(facilities, start, seed)
        else:
            events = build_events(
                start,
                seed,
                args.duration_min,
                args.with_road,
                args.auto_accept and driver is None,
                facilities,
                args.sensor_only,
            )
        extra = {"crew_telemetry": [c["crew_id"] for c in crews]} if driver else None  # --reset must reach them
        write_keys(directory, events, extra)
        if args.resume:
            events = _catch_up(events, start, elapsed)
            if driver:  # start at the resumed clock; stepping from T0 would burst crew records stamped in the past
                driver.t_s = int(elapsed // TICK_S) * TICK_S
        elif not args.seed_only:
            directory.mkdir(parents=True, exist_ok=True)
            marker.write_text(
                json.dumps(dict(start=start.isoformat(), wall_start=wall_start, speed=speed, seed=seed)),
                encoding="utf-8",
            )
        sent = stream(sink, events, start, speed, wall_start, dry_dir is not None or args.seed_only, driver)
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
