"""Dispatch console: a FastAPI backend over Lightning Tables plus a static Leaflet page.

The Global API key stays server-side; the browser only talks to this backend. Operators' ACCEPT/REJECT decisions
go back to the `decisions` topic.

Run:
    uv run console                          # http://127.0.0.1:8000, reads the deployed Lightning Tables
    uv run console --fake tmp/drill-dry-run # offline, from `uv run drill --drill --dry-run` output
"""

from __future__ import annotations

import argparse
import json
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
    CachedLightning,
    FakeLightning,
    LightningClient,
    LightningError,
    RateLimited,
    TableNotFound,
    dedupe_latest,
    select,
)

STATIC = Path(__file__).parent / "static"
# Lightning returns every upsert version newest-first by these columns (data-model.md: updated_at on the state tables).
LATEST_BY = {
    "facility_state": "updated_at",
    "zone_impact": "updated_at",
    "crews": "as_of",
    "shelter_inventory": "as_of",
    "dispatches": "recommended_at",
    "sitreps": "written_at",
}


class DecisionIn(BaseModel):
    action: str
    crew_id: str
    facility_id: str
    dispatch_id: str
    is_drill: bool


class FakeSink:
    """Appends decisions to DIR/decisions.jsonl in the same {"key", "value"} shape the drill dry run writes."""

    def __init__(self, directory: Path):
        self.path = Path(directory) / "decisions.jsonl"
        self._lock = threading.Lock()

    def publish(self, topic: str, key: str, value: dict) -> None:
        with self._lock, self.path.open("a", encoding="utf-8", newline="\n") as handle:
            handle.write(json.dumps({"key": key, "value": value}) + "\n")

    def flush(self) -> None:
        pass


def _stamp() -> str:
    now = datetime.now(timezone.utc)
    return now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"


def _facility_id(row: dict) -> dict:
    return {**row, "facility_id": row.get("facility_id") or row["key"]}


def create_app(lightning, sink) -> FastAPI:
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
            raise HTTPException(502, str(exc)) from exc

    def latest(table, **kw):
        found = rows(table, **kw)
        return dedupe_latest(found, "key", LATEST_BY[table])

    def hazards():
        # Append table: the newest row per event_id decides; an EXPIRED row ends the event.
        found = dedupe_latest(rows("hazard_events", order=("occurred_at", "DESC")), "key", "occurred_at")
        return [{**r, "event_id": r["key"]} for r in found if r.get("severity") != "EXPIRED"]

    @app.get("/api/state")
    def state():
        return [_facility_id(r) for r in latest("facility_state")]

    @app.get("/api/zones")
    def zones():
        return [{**r, "nws_zone": r.get("nws_zone") or r["key"]} for r in latest("zone_impact", optional=True)]

    @app.get("/api/hazards")
    def active_hazards():
        return hazards()

    @app.get("/api/drill")
    def drill():
        return {"active": any(h.get("is_drill") for h in hazards())}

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
        return [{**r, "dispatch_id": r["key"]} for r in latest("dispatches", optional=True)]

    @app.get("/api/sitreps")
    def sitreps():
        return [{**r, "nws_zone": r["key"]} for r in latest("sitreps", optional=True)]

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
            raise HTTPException(502, f"could not record the decision: {exc}") from exc
        return {"dispatch_id": body.dispatch_id, **value}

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
    p.add_argument("--fake", metavar="DIR", help="serve from JSONL files in DIR (drill --dry-run output)")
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
        backend, sink = FakeLightning(directory), FakeSink(directory)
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
    uvicorn.run(
        create_app(CachedLightning(backend, args.ttl), sink), host=args.host, port=args.port, log_level="warning"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
