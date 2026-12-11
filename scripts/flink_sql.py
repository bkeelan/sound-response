"""Run Flink SQL from the terminal against the deployed environment (`uv run flink-sql FILE.sql [--yes]`).

A stand-in for the Cloud Console SQL workspace during spikes and debugging: results print as plain text
that pastes cleanly into a chat. Each statement is submitted as the same principal the Terraform-managed
statements use (the app_manager service account's Flink key, terraform/sound-response/main.tf), with the
same catalog and database properties, so objects it creates have the same owner.

REST API source: scripts/pit_decisions/sql_shell.py in the sibling quickstart-streamhouse checkout
(FlinkSession: submit, wait, results with the `metadata.next` link, delete) is what the paths, body shape and
status fields below follow. Not covered by that source and therefore
UNVERIFIED: check against https://docs.confluent.io/cloud/current/flink/operate-and-deploy/flink-rest-api.html
  * the `op` integers in result rows (0 insert, 1 update_before, 2 update_after, 3 delete),
  * GET .../statements/{name}/exceptions returning {"data": [{"message": ...}]},
  * DELETE alone stopping a RUNNING statement (no separate stop PUT is sent),
  * no `principal` in the request body: the statement runs as the owner of the API key.

Cost rule: anything this command started that is still not finished when it exits (SELECTs are unbounded,
INSERTs run forever) is deleted, so nothing keeps billing. Consequence: an INSERT submitted here does not
survive the run; deploy long-lived pipelines through Terraform.

Properties: a statement that is only `SET 'key' = 'value';` applies to the statements after it, as in the
Cloud workspace. There is no RESET; put the SET lines you want at the point they should start applying
(for example `SET 'sql.snapshot.mode' = 'now';` before a bounded read of a streaming table).
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

import requests

TERMINAL_PHASES = {"COMPLETED", "FAILED", "STOPPED"}
MUTATING_KEYWORDS = ("CREATE", "DROP", "INSERT", "ALTER")
NAME_PREFIX = "cli"
OPS = {0: "+I", 1: "-U", 2: "+U", 3: "-D"}
HTTP_TIMEOUT = 30
SET_RE = re.compile(r"^SET\s+'((?:[^']|'')*)'\s*=\s*'((?:[^']|'')*)'$", re.IGNORECASE | re.DOTALL)


# --- statement splitting ----------------------------------------------------------------------------------


def split_statements(text: str) -> list[str]:
    """Split on `;` that is outside quotes and comments.

    Agent prompts hold `;` inside single-quoted strings, so a line-ending heuristic (what the quickstart's
    shell does) would cut them in half. Comments stay in the text Flink receives (they are harmless there);
    a fragment with nothing but comments is dropped.
    """
    statements: list[str] = []
    start = 0
    i = 0
    quote = ""  # the quote character we are inside, or ""
    while i < len(text):
        c = text[i]
        if quote:
            # A doubled quote is an escape and re-enters the same state on the next character.
            if c == quote:
                quote = ""
        elif c in ("'", "`", '"'):
            quote = c
        elif text.startswith("--", i):
            end = text.find("\n", i)
            i = len(text) if end < 0 else end
            continue
        elif text.startswith("/*", i):
            end = text.find("*/", i + 2)
            i = len(text) if end < 0 else end + 2
            continue
        elif c == ";":
            statements.append(text[start:i])
            start = i + 1
        i += 1
    statements.append(text[start:])
    return [s.strip() for s in statements if strip_comments(s)]


def strip_comments(sql: str) -> str:
    """The statement with `--` and `/* */` comments removed (quotes respected), for classifying only."""
    out: list[str] = []
    i = 0
    quote = ""
    while i < len(sql):
        c = sql[i]
        if quote:
            out.append(c)
            if c == quote:
                quote = ""
        elif c in ("'", "`", '"'):
            quote = c
            out.append(c)
        elif sql.startswith("--", i):
            end = sql.find("\n", i)
            i = len(sql) if end < 0 else end
            continue
        elif sql.startswith("/*", i):
            end = sql.find("*/", i + 2)
            i = len(sql) if end < 0 else end + 2
            continue
        else:
            out.append(c)
        i += 1
    return "".join(out).strip()


def parse_set(sql: str) -> tuple[str, str] | None:
    """(key, value) if the statement is only `SET 'k' = 'v'`, else None."""
    match = SET_RE.match(strip_comments(sql))
    if not match:
        return None
    return match.group(1).replace("''", "'"), match.group(2).replace("''", "'")


def is_mutating(sql: str) -> bool:
    words = strip_comments(sql).split(None, 1)
    return bool(words) and words[0].upper() in MUTATING_KEYWORDS


# --- REST API ---------------------------------------------------------------------------------------------


@dataclass
class FlinkApi:
    session: object  # requests.Session-like: get/post/delete(url, ...) -> response
    base: str  # .../sql/v1/organizations/{org}/environments/{env}/statements
    auth: tuple[str, str] = field(repr=False)  # repr=False keeps the secret out of tracebacks and logs
    pool_id: str
    properties: dict[str, str]

    def submit(self, name: str, sql: str, extra: dict[str, str]) -> None:
        body = {
            "name": name,
            "spec": {
                "statement": sql,
                "compute_pool_id": self.pool_id,
                "properties": {**self.properties, **extra},
            },
        }
        r = self.session.post(self.base, json=body, auth=self.auth, timeout=HTTP_TIMEOUT)
        if r.status_code >= 400:
            raise RuntimeError(f"submit failed ({r.status_code}): {r.text[:600]}")

    def status(self, name: str) -> dict:
        r = self.session.get(f"{self.base}/{name}", auth=self.auth, timeout=HTTP_TIMEOUT)
        if r.status_code >= 400:
            raise RuntimeError(f"status failed ({r.status_code}): {r.text[:600]}")
        return r.json()

    def page(self, url: str) -> dict:
        r = self.session.get(url, auth=self.auth, timeout=HTTP_TIMEOUT)
        if r.status_code >= 400:
            raise RuntimeError(f"results failed ({r.status_code}): {r.text[:600]}")
        return r.json()

    def exceptions(self, name: str) -> list[str]:
        try:
            r = self.session.get(f"{self.base}/{name}/exceptions", auth=self.auth, timeout=HTTP_TIMEOUT)
            return [str(e.get("message", "")) for e in (r.json().get("data") or [])]
        except (requests.RequestException, ValueError, AttributeError):
            return []

    def delete(self, name: str) -> None:
        self.session.delete(f"{self.base}/{name}", auth=self.auth, timeout=HTTP_TIMEOUT)


def phase_of(status: dict) -> str:
    return str((status.get("status") or {}).get("phase", "UNKNOWN")).upper()


def columns_of(status: dict) -> list[str]:
    cols = ((status.get("status") or {}).get("traits") or {}).get("schema", {}).get("columns") or []
    return [str(c["name"]) for c in cols]


HEARTBEAT_S = 10


def wait_ready(api: FlinkApi, name: str, query: bool, timeout: float, poll: float) -> dict:
    """Poll until finished, or (for a query) until RUNNING with a schema so results can be read.

    Prints each phase change and a heartbeat while nothing changes: an agent call or a statement stuck in PENDING
    can take a minute, and silence there is indistinguishable from a hang.
    """
    started = time.monotonic()
    deadline = started + timeout
    last_phase, last_print = None, started
    while True:
        status = api.status(name)
        phase = phase_of(status)
        now = time.monotonic()
        if phase != last_phase:
            print(f"  {phase} [{now - started:.0f}s]")
            last_phase, last_print = phase, now
        elif now - last_print >= HEARTBEAT_S:
            print(f"  still {phase} [{now - started:.0f}s]")
            last_print = now
        if phase in TERMINAL_PHASES or (query and phase == "RUNNING" and columns_of(status)):
            return status
        if now >= deadline:
            print(f"  gave up waiting after {timeout:.0f}s (--timeout)")
            return status
        time.sleep(poll)


def fetch_rows(api: FlinkApi, name: str, max_rows: int, timeout: float, poll: float, idle_pages: int = 6):
    """Yield (op, row) following `metadata.next`.

    A streaming query keeps a `next` link forever and returns empty pages once quiet, so following it blindly
    never ends: stop at the row cap, a missing `next`, `idle_pages` empty pages in a row after the first row,
    or the wall-clock timeout (which also bounds the wait for the first row).
    """
    url = f"{api.base}/{name}/results"
    seen = 0
    empty = 0
    deadline = time.monotonic() + timeout
    while seen < max_rows and time.monotonic() < deadline:
        page = api.page(url)
        data = (page.get("results") or {}).get("data") or []
        if data:
            empty = 0
            for item in data:
                yield item.get("op", 0), item.get("row") or []
                seen += 1
                if seen >= max_rows:
                    return
        else:
            empty += 1
            if seen and empty >= idle_pages:
                return
        nxt = (page.get("metadata") or {}).get("next")
        if not nxt:
            return
        url = nxt
        time.sleep(poll)


# --- output -----------------------------------------------------------------------------------------------


def _cell(value) -> str:
    text = "NULL" if value is None else value if isinstance(value, str) else json.dumps(value)
    return text.replace("\r", "").replace("\n", "\\n")


def render(columns: list[str], rows: list[tuple[int, list]], width: int | None = None) -> str:
    """A plain-text table, or one `column : value` line per cell when too wide (like lightning_table.py).

    The op column appears only when the result is a changelog with something other than inserts.
    """
    with_op = any(op != 0 for op, _ in rows)
    names = (["op"] if with_op else []) + columns
    body = [([OPS.get(op, str(op))] if with_op else []) + [_cell(v) for v in row] for op, row in rows]
    width = width or shutil.get_terminal_size((120, 24))[0]
    widths = [max([len(n), *(len(r[i]) for r in body if i < len(r))]) for i, n in enumerate(names)]
    lines: list[str] = []
    if sum(widths) + 2 * (len(widths) - 1) <= width:
        lines.append("  ".join(n.ljust(w) for n, w in zip(names, widths, strict=False)).rstrip())
        lines.append("  ".join("-" * w for w in widths))
        lines.extend("  ".join(v.ljust(w) for v, w in zip(r, widths, strict=False)).rstrip() for r in body)
    else:
        label = max(map(len, names), default=0)
        for n, r in enumerate(body):
            if n:
                lines.append("")
            lines.extend(f"{name.ljust(label)} : {value}" for name, value in zip(names, r, strict=False))
    lines.append(f"{len(rows)} row(s)")
    return "\n".join(lines)


# --- running ----------------------------------------------------------------------------------------------


def run_statement(
    api: FlinkApi, name: str, sql: str, props: dict[str, str], *, max_rows: int, timeout: float, poll: float
) -> bool:
    """Submit one statement, print the outcome, and delete it unless it finished. True unless it FAILED."""
    mutating = is_mutating(sql)
    print(f"-- statement {name}: {' '.join(strip_comments(sql).split())[:100]}")
    started = False
    t0 = time.monotonic()
    try:
        api.submit(name, sql, props)
        started = True
        status = wait_ready(api, name, query=not mutating, timeout=timeout, poll=poll)
        phase = phase_of(status)
        print(f"phase: {phase}")
        if not mutating and columns_of(status) and phase != "FAILED":
            print(f"  reading results (up to {max_rows} rows)...")
        if phase == "FAILED":
            print(f"detail: {(status.get('status') or {}).get('detail', '')[:1000]}")
            for message in api.exceptions(name):
                print(f"exception: {message[:1000]}")
            return False
        columns = columns_of(status)
        if columns and not mutating:
            rows = list(fetch_rows(api, name, max_rows, timeout, poll))
            print(render(columns, rows))
            if len(rows) >= max_rows:
                print(f"(stopped at the {max_rows}-row cap)")
        print(f"  took {time.monotonic() - t0:.1f}s")
        return True
    except RuntimeError as e:
        print(f"error: {e}")
        return False
    finally:
        if started:
            _stop_if_running(api, name)


def _stop_if_running(api: FlinkApi, name: str) -> None:
    """Delete the statement unless it already finished, so nothing keeps billing.

    Runs in `finally`, including on Ctrl-C, so it must not raise: a failed status read is treated as "might
    still be running" and the delete is attempted anyway.
    """
    try:
        phase = phase_of(api.status(name))
    except (RuntimeError, requests.RequestException, ValueError):
        phase = "UNKNOWN"
    if phase in TERMINAL_PHASES:
        return
    try:
        api.delete(name)
        print(f"stopped and deleted {name} (was {phase})")
    except requests.RequestException as e:
        print(f"COULD NOT delete {name} ({type(e).__name__}); stop it with `uv run stop`")


def run_file(
    api: FlinkApi,
    text: str,
    *,
    yes: bool = False,
    ask=input,
    max_rows: int = 50,
    timeout: float = 90,
    poll: float = 2,
    stamp: int | None = None,
) -> int:
    """Run every statement in order; stop at the first failure. Returns a process exit code."""
    statements = split_statements(text)
    if not statements:
        print("No SQL statements found.")
        return 1
    mutating = [s for s in statements if parse_set(s) is None and is_mutating(s)]
    if mutating and not yes:
        print("These statements change the environment:")
        for sql in mutating:
            print(f"  {' '.join(strip_comments(sql).split())[:100]}")
        if ask("Run them? [y/N] ").strip().lower() not in ("y", "yes"):
            print("Aborted; nothing was submitted.")
            return 1
    stamp = int(time.time()) if stamp is None else stamp
    props: dict[str, str] = {}
    n = 0
    for sql in statements:
        setting = parse_set(sql)
        if setting:
            props[setting[0]] = setting[1]
            print(f"-- property {setting[0]} = {setting[1]}")
            continue
        n += 1
        if not run_statement(
            api, f"{NAME_PREFIX}-{stamp}-{n}", sql, props, max_rows=max_rows, timeout=timeout, poll=poll
        ):
            print(f"Stopped at statement {n}.")
            return 1
    return 0


def _ask(prompt: str) -> str:
    if not sys.stdin.isatty():
        raise SystemExit("This file changes the environment; pass --yes to run it without a prompt.")
    return input(prompt)


def api_from_deployment(root: Path) -> FlinkApi:
    """Endpoint, key, pool and catalog/database from terraform/core state, as main.tf's statements use them."""
    from scripts.stop import Deployment  # lazy: pulls in the CLI helpers the tests don't need

    dep = Deployment(root)
    if not dep.infra:
        raise SystemExit("No deployment found (terraform/core has no state). Run `uv run deploy`.")
    core = dep.core
    try:
        endpoint = str(core["confluent_flink_rest_endpoint"]).rstrip("/")
        key, secret = core["app_manager_flink_api_key"], core["app_manager_flink_api_secret"]
        props = {
            "sql.current-catalog": core["confluent_environment_display_name"],
            "sql.current-database": core["confluent_kafka_cluster_display_name"],
        }
    except KeyError as e:
        raise SystemExit(f"terraform/core outputs are missing {e}; re-run `uv run deploy`.") from e
    base = f"{endpoint}/sql/v1/organizations/{dep.infra['org_id']}/environments/{dep.infra['env_id']}/statements"
    return FlinkApi(requests.Session(), base, (key, secret), dep.pool_id, props)


def main() -> None:
    # Windows consoles default to a code page; line buffering so progress shows even when piped to tee or a file.
    sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
    parser = argparse.ArgumentParser(description="Run Flink SQL from a file against the deployed environment.")
    parser.add_argument("file", help="A .sql file; statements end with ';'. `SET 'k' = 'v';` sets a property.")
    parser.add_argument("--yes", action="store_true", help="Run CREATE/DROP/INSERT/ALTER without asking.")
    parser.add_argument("--max-rows", type=int, default=50, help="Rows to read from a SELECT before stopping it.")
    parser.add_argument("--timeout", type=float, default=90, help="Seconds to wait per statement.")
    args = parser.parse_args()

    from scripts.terraform import get_project_root

    # utf-8-sig drops the byte order mark Windows PowerShell can add.
    text = Path(args.file).read_text(encoding="utf-8-sig")
    api = api_from_deployment(get_project_root())
    print(f"Running {args.file} on compute pool {api.pool_id} ({api.properties['sql.current-catalog']})")
    try:
        code = run_file(api, text, yes=args.yes, ask=_ask, max_rows=args.max_rows, timeout=args.timeout)
    except KeyboardInterrupt:
        print("\ninterrupted")
        code = 130
    raise SystemExit(code)


if __name__ == "__main__":
    main()
