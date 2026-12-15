"""Dispatch console: a FastAPI backend over Lightning Tables plus a static Leaflet page.

The Global API key stays server-side; the browser only talks to this backend. Operators' ACCEPT/REJECT decisions
go back to the `decisions` topic.

Run:
    uv run console                          # http://127.0.0.1:8000, reads the deployed Lightning Tables
    uv run console --fake tmp/drill-dry-run # offline, from `uv run drill --drill --dry-run` output
    uv run console --fake data/drill-timeline --speed 10  # a recorded drill played forward (scripts/drill_timeline.py)
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import threading
from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from scripts import local_kafka
from scripts.lightning_client import (
    MAX_ROWS,
    CachedLightning,
    FakeLightning,
    LightningClient,
    LightningError,
    RateLimited,
    TableNotFound,
    TimelineLightning,
    dedupe_latest,
    is_timeline,
    select,
)
from scripts.producer import _json_default

log = logging.getLogger("uvicorn.error")  # uvicorn's handler, so it shows at log_level warning without extra setup
STATIC = Path(__file__).parent / "static"
REPO_TMP = Path(__file__).resolve().parent.parent / "tmp"
# Lightning returns every upsert version newest-first by these columns (data-model.md: updated_at on the state tables).
LATEST_BY = {
    "facility_state": "updated_at",
    "zone_impact": "updated_at",
    "crews": "as_of",
    "shelter_inventory": "as_of",
    "dispatches": "recommended_at",
    "sitreps": "written_at",
    "decisions": "decided_at",
}
# The chart is anchored on the run's first flagged reading, not on "now": the live 60-reading window (5 minutes) slid
# past a spike within minutes while its hazard stayed live for 15, so the headline quoted a reading the chart no longer
# showed. Readings from SENSOR_BEFORE ahead of the flag to SENSOR_AFTER behind it are served (about 7 minutes at the
# 5 s cadence); a run with no flag gets its newest SENSOR_NEWEST. Each Lightning query returns at most MAX_ROWS, so a
# run longer than that is read in pages by ts, up to SENSOR_PAGES.
SENSOR_BEFORE, SENSOR_AFTER, SENSOR_NEWEST, SENSOR_PAGES = 24, 60, 60, 5
# A dispatch's status only moves forward (data-model.md: dispatches), so the higher rank is the newer version.
STATUS_RANK = {"OFFERED": 0, "ACCEPTED": 1, "SUPERSEDED": 2}


def _flagged(row: dict) -> bool:
    return bool(row.get("by_ml") or row.get("by_rule"))


def read_sensor_rows(read, facility_id: str, run_id: str | None = None) -> list[dict]:
    """One bridge's readings of one run, newest first, paged by ts until the run's first flagged reading is behind us.

    `read(where)` returns one Lightning page newest first (at most MAX_ROWS). Without `run_id` the newest reading's
    run is used, so a drill re-run does not blend into the previous one's line. Paging stops at a short page (the
    run's start), at a page with no flagged reading once an earlier page had one (the first flag then lies in the
    pages already read), or at SENSOR_PAGES. A failed page ends the read with what is
    already held; the chart is secondary data.
    """
    out: list[dict] = []
    seen_flag = False
    for _ in range(SENSOR_PAGES):
        where = [("facility_id", "=", facility_id)] + ([("run_id", "=", run_id)] if run_id else [])
        if out:
            where.append(("ts", "<", out[-1]["ts"]))
        try:
            page = read(where)
        except HTTPException:
            if not out:
                raise
            break
        if not page:
            break
        if not run_id:
            run_id = page[0].get("run_id")
            page = [r for r in page if r.get("run_id") == run_id]
        out.extend(page)
        has_flag = any(_flagged(r) for r in page)
        if len(page) < MAX_ROWS or (seen_flag and not has_flag):
            break
        seen_flag = seen_flag or has_flag
    return out


def anchor_window(rows: list[dict]) -> list[dict]:
    """The readings the chart shows, newest first: around the run's first flagged reading, else the newest few."""
    flag = next((i for i, r in enumerate(reversed(rows)) if _flagged(r)), None)  # index from the oldest
    if flag is None:
        return rows[:SENSOR_NEWEST]
    oldest_first = rows[::-1]
    return oldest_first[max(0, flag - SENSOR_BEFORE) : flag + SENSOR_AFTER + 1][::-1]


class DecisionIn(BaseModel):
    action: str
    crew_id: str
    facility_id: str
    dispatch_id: str
    is_drill: bool


class FakeSink:
    """Appends decisions to DIR/decisions.jsonl in the {"key", "value"} shape the drill dry run writes.

    Under --fake the console passes tmp/, never the replay directory.
    """

    def __init__(self, directory: Path):
        self.path = Path(directory) / "decisions.jsonl"
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()

    def publish(self, topic: str, key: str, value: dict) -> None:
        with self._lock, self.path.open("a", encoding="utf-8", newline="\n") as handle:
            handle.write(json.dumps({"key": key, "value": value}, default=_json_default) + "\n")

    def flush(self) -> None:
        pass


def _stamp() -> datetime:
    # A datetime, not a string: the registered `decisions` schema types decided_at as a timestamp long and Avro
    # rejects an ISO string. producer.py's drill rows pass datetimes the same way; _json_default renders them as
    # the same ISO text for the dry-run file and the HTTP response.
    return datetime.now(timezone.utc)


def _facility_id(row: dict) -> dict:
    return {**row, "facility_id": row.get("facility_id") or row["key"]}


def sort_dispatches(rows: list[dict]) -> list[dict]:
    """Group cards by facility, the facility with the newest card first, and within it newest first.

    A replacement can share `recommended_at` with the card it supersedes, so a tie falls back to the
    `superseded_by` chain: a card sorts below every card that replaced it, directly or through a re-plan of a
    re-plan (A -> B -> C renders C, B, A).
    """
    by_id = {r.get("dispatch_id"): r for r in rows}

    def stamp(row):
        return row.get("recommended_at") or ""

    def hops(row):
        # Steps to reach a card that is not superseded; a SUPERSEDED card with no (or an unseen) superseded_by
        # still counts one. Capped so a cycle in bad data cannot hang.
        n = 0
        while row.get("status") == "SUPERSEDED" and n < len(rows):
            n += 1
            row = by_id.get(row.get("superseded_by"), {})
        return n

    newest: dict[str, str] = {}
    for r in rows:
        f = r.get("facility_id") or ""
        newest[f] = max(newest.get(f, ""), stamp(r))

    def order(row):
        f = row.get("facility_id") or ""
        return (newest[f], f, stamp(row), -hops(row))

    return sorted(rows, key=order, reverse=True)


def create_app(lightning, sink, *, fake: bool = False) -> FastAPI:
    """`fake` marks an offline replay so the page can say it is not live."""
    app = FastAPI(title="Sound Response dispatch console", docs_url=None, redoc_url=None)

    def rows(table, *, optional=False, where=(), order=None, limit=200):
        try:
            return lightning.query(select(table, where, order or (LATEST_BY.get(table, "key"), "DESC"), limit))
        except TableNotFound:
            if optional:
                return []
            raise HTTPException(503, f"{table} has no Lightning Table yet") from None
        except RateLimited as exc:
            raise HTTPException(
                429, str(exc), headers={"Retry-After": exc.retry_after} if exc.retry_after else None
            ) from exc
        except LightningError as exc:
            log.exception("Lightning read of %s failed", table)
            raise HTTPException(502, str(exc)) from exc

    def latest(table, **kw):
        found = rows(table, **kw)
        if table == "dispatches":
            # SQL ORDER BY leaves ties in any order, and a dispatch's OFFERED and SUPERSEDED versions share
            # recommended_at. A status only moves forward, so rank it to put the newest version first on a tie.
            # sorted(), not sort(): the list may be the cached Lightning result shared with other requests.
            found = sorted(
                found,
                key=lambda r: (r.get("recommended_at") or "", STATUS_RANK.get(r.get("status"), 0)),
                reverse=True,
            )
        return dedupe_latest(found, "key", LATEST_BY[table])

    def hazards():
        # Append table: the newest row per event_id decides; an EXPIRED row ends the event.
        found = dedupe_latest(rows("hazard_events", order=("occurred_at", "DESC")), "key", "occurred_at")
        return [{**r, "event_id": r["key"]} for r in found if r.get("severity") != "EXPIRED"]

    @app.get("/api/state")
    def state():
        return [_facility_id(r) for r in latest("facility_state")]

    @app.get("/api/sensors")
    def sensors(facility_id: str, run_id: str | None = None):
        # The page always passes run_id (parsed from the hazard id). Without it the newest run by ts wins, which is a
        # convenience for ad-hoc calls, not something the page relies on.
        # Append-only table, so the newest rows are the chart, not a newest-version-per-key collapse. Secondary data
        # like sitreps: the page draws the chart beside a risk it already knows, so a missing table or a failed read
        # is an empty chart, never an error banner.
        try:
            found = read_sensor_rows(
                lambda where: rows("sensor_readings_scored", optional=True, where=where, order=("ts", "DESC")),
                facility_id,
                run_id,
            )
        except HTTPException:
            return []
        return anchor_window(found)

    @app.get("/api/zones")
    def zones():
        return [{**r, "nws_zone": r.get("nws_zone") or r["key"]} for r in latest("zone_impact", optional=True)]

    @app.get("/api/hazards")
    def active_hazards():
        return hazards()

    @app.get("/api/drill")
    def drill():
        # A drill is still running for the operator while its cards offer decisions, even after the hazard row has
        # expired out of hazards(); the banner follows either.
        offers = latest("dispatches", optional=True)
        active = any(h.get("is_drill") for h in hazards()) or any(d.get("is_drill") for d in offers)
        # A played-forward replay also says which drill minute is showing; a single snapshot has no position.
        position = getattr(getattr(lightning, "backend", lightning), "position", None)
        return {"active": active, "fake": fake, **({"replay": position()} if position else {})}

    @app.get("/api/crews")
    def crews():
        telemetry = rows("crew_telemetry", optional=True, order=("ts", "DESC"))  # newest first
        points: dict[str, list[dict]] = {}
        for p in telemetry:
            pts = points.setdefault(p["key"], [])
            if len(pts) < 2:
                pts.append({k: p.get(k) for k in ("ts", "lat", "lon", "speed_kph", "heading")})
        return [{**r, "crew_id": r["key"], "telemetry": points.get(r["key"], [])} for r in latest("crews")]

    @app.get("/api/shelters")
    def shelters():
        return [{**r, "shelter_id": r["key"]} for r in latest("shelter_inventory")]

    @app.get("/api/dispatches")
    def dispatches():
        return sort_dispatches([{**r, "dispatch_id": r["key"]} for r in latest("dispatches", optional=True)])

    @app.get("/api/sitreps")
    def sitreps():
        # Secondary data: the table may not be deployed yet, and a failed or rate-limited read must never cost the
        # operator the cards. The page fetches this on its own timer, so an empty list is the whole failure story;
        # the cause is logged by rows().
        try:
            return [{**r, "nws_zone": r.get("nws_zone") or r["key"]} for r in latest("sitreps", optional=True)]
        except HTTPException:
            return []

    def sink_decisions():
        # Under --fake the console writes to its own file (tmp/decisions.jsonl), which FakeLightning does not read;
        # a replay directory may carry decisions.jsonl of its own, so both feed the list. A live sink has no path.
        path = getattr(sink, "path", None)
        if not fake or path is None or not Path(path).exists():
            return []
        found = []
        with Path(path).open(encoding="utf-8") as handle:
            for line in handle:
                if line.strip():
                    rec = json.loads(line)
                    if rec.get("value") is not None:
                        found.append({"key": rec["key"], **rec["value"]})
        return found

    @app.get("/api/decisions")
    def recorded_decisions():
        # Display-only and secondary, like sitreps: the table may not be deployed, and a failed read must never cost
        # the operator the cards. The page fetches this on its own timer; [] is the whole failure story.
        try:
            # Copies: rows() may hand back the cached Lightning result shared with other requests.
            found = [dict(r) for r in rows("decisions", optional=True)]
            replay = getattr(getattr(lightning, "backend", lightning), "directory", None)
            own = Path(replay) / "decisions.jsonl" if replay else None
            sink_file = getattr(sink, "path", None)
            if not (own and sink_file and Path(sink_file).resolve() == own.resolve()):  # else already read above
                found += sink_decisions()
        except (HTTPException, OSError, ValueError):
            return []
        # decided_at is a datetime in the sink file ("T", offset) and "YYYY-MM-DD HH:MM:SS" from Lightning; compare
        # both as one shape so the newest wins whichever source it came from.
        for r in found:
            r["_at"] = str(r.get("decided_at") or "").replace("T", " ").removesuffix("Z").split("+")[0]
        newest = dedupe_latest(sorted(found, key=lambda r: r["_at"], reverse=True), "key", "_at")
        return [{**{k: v for k, v in r.items() if k != "_at"}, "dispatch_id": r["key"]} for r in newest]

    @app.post("/api/decisions")
    def decide(body: DecisionIn):
        action = body.action.upper()
        if action not in ("ACCEPT", "REJECT"):
            raise HTTPException(422, "action must be ACCEPT or REJECT")
        value = {
            "decided_at": _stamp(),
            "action": action,
            "crew_id": body.crew_id,
            "facility_id": body.facility_id,
            "is_drill": body.is_drill,
        }
        try:
            sink.publish("decisions", body.dispatch_id, value)
            sink.flush()
        except Exception as exc:  # Kafka and file errors alike: the operator needs to see it, not a stack trace
            log.exception("could not record the decision for %s", body.dispatch_id)
            raise HTTPException(502, f"could not record the decision: {exc}") from exc
        return {"dispatch_id": body.dispatch_id, **json.loads(json.dumps(value, default=_json_default))}

    @app.get("/")
    def index():
        return FileResponse(STATIC / "index.html")

    app.mount("/static", StaticFiles(directory=STATIC), name="static")
    return app


def _live_backends(local: bool = False):
    from scripts import setup_rtce as rtce
    from scripts.producer import KafkaSink

    creds_file = rtce._find_credentials_file()
    creds = rtce._load_env_file(creds_file)
    key, secret = creds.get(rtce._CRED_KEY, ""), creds.get(rtce._CRED_SECRET, "")
    if not key or not secret:
        sys.exit(
            f"No Global API key in credentials.env ({rtce._CRED_KEY}). Run `uv run deploy` or `uv run setup-rtce`."
        )
    infra = rtce._get_infra(creds_file)
    host = f"https://sql.{infra['region']}.{infra.get('cloud', 'aws').lower() or 'aws'}.confluent.cloud"
    client = LightningClient(host, key, secret, infra["env_id"], infra["cluster_id"])
    return client, KafkaSink(local_kafka.resolve_credentials(local))


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="console", description="Sound Response dispatch console.")
    p.add_argument(
        "--fake", metavar="DIR", help="serve from JSONL files in DIR (drill --dry-run output, a snapshot or a timeline)"
    )
    p.add_argument(
        "--speed", type=float, default=10.0, help="with a timeline DIR: drill seconds played per real second"
    )
    local_kafka.add_local_argument(p)
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--host", default="127.0.0.1", help="bind address; the console has no login, keep it local")
    p.add_argument("--ttl", type=float, default=3.0, help="seconds a Lightning result is cached")
    return p


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    if args.fake:
        directory = Path(args.fake)
        if not directory.is_dir():
            sys.exit(
                f"{directory} does not exist. Create it with: uv run drill --drill --dry-run {directory} --speed 1000"
            )
        # Decisions go to tmp/, not into the replay directory: data/drill-replay is committed and must stay clean.
        if args.speed <= 0:
            sys.exit("--speed must be above 0")
        backend = TimelineLightning(directory, args.speed) if is_timeline(directory) else FakeLightning(directory)
        sink = FakeSink(REPO_TMP)
        if local_kafka.enabled(
            args.local
        ):  # offline reads, but decisions go to the local broker as they would to the cloud
            from scripts.producer import KafkaSink

            sink = KafkaSink(local_kafka.resolve_credentials(True))
    else:
        backend, sink = _live_backends(args.local)
    import uvicorn

    from scripts.local_port import ensure_port_free

    ensure_port_free(args.host, args.port, "console")
    app = create_app(CachedLightning(backend, args.ttl), sink, fake=bool(args.fake))
    uvicorn.run(app, host=args.host, port=args.port, log_level="warning")
    return 0


if __name__ == "__main__":
    sys.exit(main())
