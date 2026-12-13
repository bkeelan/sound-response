"""Lightning Queries client, an offline fake with the same interface, and a small TTL cache in front of either.

The console only ever issues the fixed query shape built by `select()` (`SELECT * FROM `t` [WHERE ...]
[ORDER BY ...] LIMIT n`), so the fake is a shape matcher over JSONL files rather than a SQL engine.
"""

from __future__ import annotations

import json
import re
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

MAX_ROWS = 200  # Lightning returns at most this many rows per query, whatever LIMIT says
PATHS = ("/query/v1", "/query/v1alpha1")
# Error codes the quickstart observed for a topic whose Lightning Table is missing or still loading.
_MISSING_CODES = ("FE_TABLE_NOT_FOUND", "FE_CUSTOMER_NOT_FOUND", "DP_TABLE_NOT_AVAILABLE")
_NUMERIC = {"INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "DOUBLE", "FLOAT", "DECIMAL", "REAL"}


class LightningError(RuntimeError):
    def __init__(self, message: str, status: int | None = None, retry_after: str | None = None):
        super().__init__(message)
        self.status = status
        self.retry_after = retry_after


class RateLimited(LightningError):
    """HTTP 429. The limit is shared with the MCP tools and its value is undocumented."""


class TableNotFound(LightningError):
    """No Lightning Table (yet) for this topic; callers whose table arrives later treat it as empty."""


def _literal(value) -> str:
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return repr(value)
    return "'" + str(value).replace("'", "''") + "'"


def select(table: str, where=(), order_by: tuple[str, str] | None = None, limit: int = MAX_ROWS) -> str:
    """The one query shape the console uses. `where` is (column, op, value) triples joined with AND.

    Columns are double-quoted so reserved words ("name", "type", "action", "key") work.
    """
    if not re.fullmatch(r"[a-z_][a-z0-9_]*", table):
        raise ValueError(f"invalid table {table!r}")
    sql = f"SELECT * FROM `{table}`"
    if where:
        sql += " WHERE " + " AND ".join(f'"{c}" {op} {_literal(v)}' for c, op, v in where)
    if order_by:
        sql += f' ORDER BY "{order_by[0]}" {order_by[1].upper()}'
    return f"{sql} LIMIT {min(limit, MAX_ROWS)}"


def dedupe_latest(rows: list[dict], key: str, order_col: str) -> list[dict]:
    """One row per `key`, the one with the greatest `order_col`; a tie keeps the row seen first.

    The `/query/v1alpha1` fallback returns every upsert version (AGENTS.md), so readers must collapse them. Callers
    read `ORDER BY order_col DESC`, so on a tie the first row is the newer version: an OFFERED dispatch and the
    SUPERSEDED version of it can share `recommended_at`. ISO-8601 UTC timestamps sort correctly as strings; None
    sorts oldest.
    """
    best: dict = {}
    for row in rows:
        k = row.get(key)
        cur = best.get(k)
        if cur is None or _sortable(row.get(order_col)) > _sortable(cur.get(order_col)):
            best[k] = row
    return list(best.values())


def _sortable(value):
    return (0, "") if value is None else (1, value if isinstance(value, (int, float)) else str(value))


def _coerce(value, type_name: str):
    """/query/v1 JSON rows hold string-encoded values; turn the typed ones back into numbers and booleans."""
    if not isinstance(value, str):
        return value
    base = type_name.upper().split("(")[0].strip()
    try:
        if base in _NUMERIC:
            return float(value) if re.search(r"[.eE]", value) else int(value)
        if base == "BOOLEAN":
            return value.lower() == "true"
    except ValueError:
        return value
    return value


def _rows_from(result: dict) -> list[dict]:
    columns = result.get("schema", {}).get("columns", [])
    names = [c["name"].lower() for c in columns]  # the docs show upper-case names; Flink's are lower-case
    types = [(c.get("type") or {}).get("type", "") for c in columns]
    return [{n: _coerce(v, t) for n, v, t in zip(names, row, types, strict=False)} for row in result.get("data", [])]


class LightningClient:
    """Live backend. Prefers the documented `/query/v1`, falls back to the `/query/v1alpha1` the quickstart used."""

    def __init__(self, host: str, api_key: str, api_secret: str, catalog: str, database: str, session=None):
        self.host = host.rstrip("/")
        self.auth = (api_key, api_secret)
        self.catalog, self.database = catalog, database
        self.session = session or requests.Session()
        self.path: str | None = None  # the path that last answered, so later calls skip the probe

    def query(self, sql: str, max_rows: int = MAX_ROWS) -> list[dict]:
        max_rows = min(max_rows, MAX_ROWS)
        for path in [self.path] if self.path else PATHS:
            body = {"catalog_name": self.catalog, "database_name": self.database, "query": sql}
            if path == "/query/v1":
                body["options"] = {"max_result_rows": max_rows}
            try:
                resp = self.session.post(self.host + path, auth=self.auth, json=body, timeout=15)
            except requests.RequestException as exc:
                raise LightningError(f"Lightning request failed: {exc}") from exc
            if resp.status_code in (404, 405) and not self._has_errors(resp) and path != PATHS[-1]:
                continue  # the route does not exist; a real "table not available" 404 carries an errors body
            self.path = path
            return self._handle(resp)[:max_rows]
        raise LightningError("no Lightning query endpoint answered")

    @staticmethod
    def _has_errors(resp) -> bool:
        try:
            return bool(resp.json().get("errors"))
        except ValueError:
            return False

    def _handle(self, resp) -> list[dict]:
        if resp.status_code == 200:
            return _rows_from(resp.json().get("result", {}))
        if resp.status_code == 202:
            return self._follow(resp)
        text = resp.text[:300]
        if resp.status_code == 429:
            after = resp.headers.get("Retry-After")
            raise RateLimited(
                f"Lightning rate limit hit (HTTP 429){'; retry after ' + after + ' s' if after else ''}",
                429,
                after,
            )
        if resp.status_code == 404 or any(code in resp.text for code in _MISSING_CODES):
            raise TableNotFound(f"Lightning Table not available: {text}", resp.status_code)
        raise LightningError(f"Lightning query returned HTTP {resp.status_code}: {text}", resp.status_code)

    def _follow(self, resp) -> list[dict]:
        """A large or slow result arrives as a 202: poll the job status, then fetch the presigned result URL once.

        Assumption (docs do not show the downloaded payload): it is the same JSON result object, possibly wrapped
        in {"result": ...}; the 202 body's schema is used when the download carries none.
        """
        result = resp.json().get("result", {})
        location = resp.headers.get("Location")
        for _ in range(20):
            if result.get("result_urls"):
                break
            if not location:
                raise LightningError("Lightning returned 202 without a status location", 202)
            time.sleep(0.5)
            status = self.session.get(self.host + location, auth=self.auth, timeout=15)
            body = status.json() if status.status_code == 200 else {}
            result = body.get("result", result)
            if result.get("state") == "FAILED" or body.get("state") == "FAILED":
                raise LightningError(f"Lightning job failed: {status.text[:300]}", 202)
        urls = result.get("result_urls") or []
        if not urls:
            raise LightningError("Lightning job produced no result URL in time", 202)
        url = urls[0].get("url") if isinstance(urls[0], dict) else urls[0]
        download = self.session.get(url, timeout=30)  # presigned: no Authorization header
        if download.status_code != 200:
            raise LightningError(
                f"Lightning result download returned HTTP {download.status_code}", download.status_code
            )
        payload = download.json()
        payload = payload.get("result", payload)
        payload.setdefault("schema", resp.json().get("result", {}).get("schema", {}))
        return _rows_from(payload)


_SHAPE = re.compile(
    r'^SELECT \* FROM `(?P<t>\w+)`(?: WHERE (?P<w>.+?))?(?: ORDER BY "(?P<oc>\w+)" (?P<od>ASC|DESC))? LIMIT (?P<n>\d+)$'
)
_COND = re.compile(r'^"(?P<c>\w+)" (?P<op>=|<=|>=|<|>) (?P<v>\'(?:[^\']|\'\')*\'|-?[\d.]+|TRUE|FALSE)$')


def _parse_literal(text: str):
    if text.startswith("'"):
        return text[1:-1].replace("''", "'")
    if text in ("TRUE", "FALSE"):
        return text == "TRUE"
    return float(text) if "." in text else int(text)


class FakeLightning:
    """Serves `select()` queries from `<topic>.jsonl` files ({"key", "value"} per line, as drill --dry-run writes).

    Every appended line is a version, so upsert tables behave like live Lightning (all versions, deduped by the
    caller). `facility_state` falls back to every facility at risk OK when no derived file exists, because the
    dry run has no Flink to compute it.
    """

    def __init__(self, directory: Path):
        self.directory = Path(directory)

    def _load(self, table: str) -> list[dict]:
        path = self.directory / f"{table}.jsonl"
        if not path.exists():
            if table == "facility_state" and (self.directory / "facilities.jsonl").exists():
                return [
                    {
                        **r,
                        "risk": "OK",
                        "top_event_id": None,
                        "top_kind": None,
                        "source": None,
                        "is_drill": False,
                        "since": r.get("as_of"),
                    }
                    for r in self._load("facilities")
                ]
            raise TableNotFound(f"no {path.name} in {self.directory}")
        rows = []
        with path.open(encoding="utf-8") as handle:
            for line in handle:
                if line.strip():
                    rec = json.loads(line)
                    if rec.get("value") is not None:  # a tombstone carries no row
                        rows.append({"key": rec["key"], **rec["value"]})
        return rows

    def query(self, sql: str, max_rows: int = MAX_ROWS) -> list[dict]:
        m = _SHAPE.match(sql)
        if not m:
            raise LightningError(f"FakeLightning does not understand: {sql}")
        rows = self._load(m["t"])
        for part in m["w"].split(" AND ") if m["w"] else []:
            c = _COND.match(part)
            if not c:
                raise LightningError(f"FakeLightning does not understand condition: {part}")
            rows = [r for r in rows if _compare(r.get(c["c"]), c["op"], _parse_literal(c["v"]))]
        if m["oc"]:
            # Each appended line is a newer version, so DESC lists later lines first on a tie, as dedupe_latest expects.
            descending = m["od"] == "DESC"
            rows = sorted(
                rows[::-1] if descending else rows, key=lambda r: _sortable(r.get(m["oc"])), reverse=descending
            )
        return rows[: min(int(m["n"]), max_rows, MAX_ROWS)]


def is_timeline(directory: Path) -> bool:
    """A directory written by scripts/drill_timeline.py, rather than one snapshot or a drill dry run."""
    return (Path(directory) / "timeline.json").exists()


def _utc_seconds(text: str) -> float:
    return datetime.strptime(text, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp()


def _drill_clock(seconds: float) -> str:
    sign, s = ("-" if seconds < 0 else "+"), int(abs(seconds))
    return f"T{sign}{s // 60}:{s % 60:02d}"


class TimelineLightning(FakeLightning):
    """Plays a recorded drill forward: serves the frame of a drill timeline that `speed` x the time since the first
    query has reached, then holds the last frame.

    Each row line carries the frames it was served in ({"from", "to", "key", "value"}), so a frame serves exactly
    what that snapshot held. The clock starts at the first query rather than at construction, so a viewer who
    opens the page a minute after `uv run console` still sees the drill from its start. `clock` is injectable for
    tests; it must be monotonic, since a wall clock stepping back would replay frames backwards.
    """

    def __init__(self, directory: Path, speed: float = 10.0, clock=time.monotonic):
        super().__init__(directory)
        manifest = json.loads((self.directory / "timeline.json").read_text(encoding="utf-8"))
        times = [_utc_seconds(t) for t in manifest["frames"]]
        self.offsets = [t - times[0] for t in times]  # seconds of drill from the first frame
        start = manifest.get("drill_start")
        self.at_drill = [t - (_utc_seconds(start) if start else times[0]) for t in times]  # T+ of each frame
        self.speed, self.clock = speed, clock
        self._started: float | None = None
        self._lines: dict[str, list[dict]] = {}
        self._lock = threading.Lock()

    def frame(self) -> int:
        with self._lock:
            now = self.clock()
            if self._started is None:
                self._started = now
            played = (now - self._started) * self.speed
        return max(i for i, offset in enumerate(self.offsets) if offset <= played or i == 0)

    def position(self) -> dict:
        """What the status line shows: the drill minute of the frame being served, and whether it is the last."""
        f, last = self.frame(), len(self.offsets) - 1
        label = f"{_drill_clock(self.at_drill[f])} of {_drill_clock(self.at_drill[last])[2:]}, {self.speed:g}x"
        return {"frame": f, "frames": last + 1, "label": label, "ended": f == last, "speed": self.speed}

    def _load(self, table: str) -> list[dict]:
        if table not in self._lines:
            path = self.directory / f"{table}.jsonl"
            if not path.exists():
                raise TableNotFound(f"no {path.name} in {self.directory}")
            with path.open(encoding="utf-8") as handle:
                self._lines[table] = [json.loads(line) for line in handle if line.strip()]
        f = self.frame()
        return [
            {"key": r["key"], **r["value"]}
            for r in self._lines[table]
            if r["from"] <= f <= r["to"] and r.get("value") is not None
        ]


def _compare(left, op: str, right) -> bool:
    if left is None:
        return False
    if isinstance(right, str):
        left = str(left)
    return {"=": left == right, "<": left < right, "<=": left <= right, ">": left > right, ">=": left >= right}[op]


class CachedLightning:
    """Same interface as the backends. A repeated query within `ttl` seconds is served from memory.

    The page polls every table; this keeps the cloud at about one request per table per `ttl`, well under the
    undocumented shared rate limit. On a backend error a stale entry (up to `stale_for` s old) is served instead.
    """

    def __init__(self, backend, ttl: float = 3.0, stale_for: float = 60.0, clock=time.monotonic):
        self.backend, self.ttl, self.stale_for, self.clock = backend, ttl, stale_for, clock
        self._entries: dict[tuple[str, int], tuple[float, list[dict]]] = {}
        self._lock = threading.Lock()

    def query(self, sql: str, max_rows: int = MAX_ROWS) -> list[dict]:
        key, now = (sql, max_rows), self.clock()
        with self._lock:
            hit = self._entries.get(key)
            if hit and now - hit[0] < self.ttl:
                return hit[1]
            try:
                rows = self.backend.query(sql, max_rows)
            except TableNotFound:
                raise
            except LightningError:
                if hit and now - hit[0] < self.stale_for:
                    return hit[1]
                raise
            self._entries[key] = (now, rows)
            return rows
