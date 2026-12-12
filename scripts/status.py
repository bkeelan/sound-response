"""Read-only health report for a deployment (`uv run status`).

Every check is a `list`/`describe` call; nothing here runs, stops or changes anything. A component
whose check has no confirmed CLI subcommand reports "? unknown" instead of a guess.

Expected names come from terraform/sound-response outputs (`source_topics`, `served_topics`) so they
are not copied here; docs/data-model.md is the contract those outputs implement.
"""

from __future__ import annotations

import sys
import time
from collections import Counter
from collections.abc import Iterator

from scripts import setup_rtce as rtce
from scripts.stop import Deployment, json_from, list_statements, run_cli
from scripts.terraform import get_project_root

OK, BAD, UNKNOWN = "✓", "✗", "?"

Row = tuple[str, str, str]

# Every statement terraform/sound-response/main.tf creates is named `sound-...` (its `statement_name`).
# stop.py stops everything in the environment, so this is the only place that rule lives; the
# environment can also hold unrelated statements (workspace queries, spikes) that must not fail the row.
PIPELINE_PREFIX = "sound-"


def check_environment(dep: Deployment) -> Row:
    r = run_cli(["environment", "describe", dep.infra["env_id"], "-o", "json"])
    return (OK if r.returncode == 0 else BAD, "environment", dep.infra["env_id"])


def check_cluster(dep: Deployment) -> Row:
    args = ["kafka", "cluster", "describe", dep.infra["cluster_id"], "--environment", dep.infra["env_id"], "-o", "json"]
    r = run_cli(args)
    return (OK if r.returncode == 0 else BAD, "cluster", dep.infra["cluster_id"])


def check_compute_pool(dep: Deployment) -> Row:
    if not dep.pool_id:
        return (BAD, "compute pool", "no confluent_flink_compute_pool_id in terraform/core state")
    args = ["flink", "compute-pool", "list", "--region", dep.infra["region"], "--environment", dep.infra["env_id"]]
    r = run_cli([*args, "-o", "json"])
    return (OK if r.returncode == 0 and dep.pool_id in r.stdout else BAD, "compute pool", dep.pool_id)


def check_source_topics(dep: Deployment, expected: list[str]) -> Row:
    if not expected:
        return (UNKNOWN, "source topics", "unknown: terraform/sound-response has no state")
    args = ["kafka", "topic", "list", "--cluster", dep.infra["cluster_id"], "--environment", dep.infra["env_id"]]
    r = run_cli([*args, "-o", "json"])
    if r.returncode != 0:
        return (BAD, "source topics", "could not list topics")
    try:
        present = {str(i.get("name") or i.get("topic_name") or "") for i in json_from(r.stdout)} - {""}
    except (ValueError, AttributeError):
        present = set()
    if not present:
        return (UNKNOWN, "source topics", "unknown: topic list not readable")
    missing = [t for t in expected if t not in present]
    detail = f"{len(expected) - len(missing)}/{len(expected)}" + (f", missing: {', '.join(missing)}" if missing else "")
    return (BAD if missing else OK, "source topics", detail)


def check_statements(dep: Deployment) -> Row:
    try:
        statements = list_statements(dep)
    except (RuntimeError, ValueError) as e:
        return (BAD, "flink statements", f"could not list ({e})")
    pipeline = [s for s in statements if s["name"].startswith(PIPELINE_PREFIX)]
    counts = Counter(s["phase"] for s in pipeline)
    failed = [s["name"] for s in pipeline if s["phase"] == "FAILED"]
    other_failed = [s["name"] for s in statements if s["phase"] == "FAILED" and s not in pipeline]
    detail = f"{counts['RUNNING']} RUNNING, {counts['STOPPED']} STOPPED, {counts['FAILED']} FAILED"
    # Every other phase too: CREATE TABLE statements end COMPLETED, and a materialized table that is
    # PENDING or DEGRADED would otherwise vanish from the count.
    others = sorted(set(counts) - {"RUNNING", "STOPPED", "FAILED"})
    if others:
        detail += ", " + ", ".join(f"{counts[p]} {p}" for p in others)
    if failed:
        detail += f" ({', '.join(failed)})"
    if other_failed:
        detail += f"; note: {len(other_failed)} FAILED outside the pipeline ({', '.join(other_failed)})"
    return (BAD if failed or not pipeline else OK, "flink statements", detail)


def check_lightning(dep: Deployment, served: list[str]) -> Row:
    if not served:
        return (UNKNOWN, "lightning tables", "unknown: no served_topics output")
    key = str(dep.core.get("rtce_global_api_key", ""))
    secret = str(dep.core.get("rtce_global_api_secret", ""))
    phases = rtce.rtce_topic_phases(key, secret, dep.infra)
    if not phases:
        # Both lookups can come back empty without an error, so an empty answer is not proof of absence.
        return (BAD, "lightning tables", f"none listed for {len(served)} served topics; see the warning above")
    bad = [f"{t} ({phases.get(t, 'MISSING')})" for t in served if phases.get(t) != "ACTIVE"]
    detail = f"{len(served) - len(bad)}/{len(served)} ACTIVE" + (f", not ready: {', '.join(bad)}" if bad else "")
    return (BAD if bad else OK, "lightning tables", detail)


def check_connection(dep: Deployment) -> Row:
    return (OK if rtce.agent_connection_exists(dep.infra) else BAD, "RTCE connection", rtce.AGENT_CONNECTION)


def check_agents() -> Row:
    # `confluent flink --help` lists no agent subcommand, so there is nothing safe to call.
    return (UNKNOWN, "agents", "unknown: no confluent CLI subcommand lists Flink agents")


def checks(dep: Deployment) -> Iterator[Row]:
    """Each check runs only when its row is requested, so main can print rows as they finish."""
    outputs = rtce._read_terraform_outputs(dep.root / "terraform" / "sound-response" / "terraform.tfstate")
    yield check_environment(dep)
    yield check_cluster(dep)
    yield check_compute_pool(dep)
    yield check_source_topics(dep, outputs.get("source_topics") or [])
    yield check_statements(dep)
    yield check_lightning(dep, outputs.get("served_topics") or [])
    yield check_connection(dep)
    yield check_agents()


def collect(dep: Deployment) -> list[Row]:
    return list(checks(dep))


def render_row(row: Row) -> str:
    mark, label, detail = row
    return f"{mark} {label:<18}{detail}"


def render(rows: list[Row]) -> str:
    return "\n".join(render_row(row) for row in rows)


def main() -> None:
    dep = Deployment(get_project_root())
    if not dep.infra:
        sys.exit(f"{BAD} no deployment: terraform/core has no state. Run `uv run deploy`.")
    print(
        f"Checking {dep.infra['env_id']} in {dep.infra['region']} (each check is a Confluent Cloud call)...", flush=True
    )
    any_bad = False
    started = time.monotonic()
    for row in checks(dep):
        elapsed = time.monotonic() - started
        print(f"{render_row(row)}  [{elapsed:.0f}s]", flush=True)
        any_bad = any_bad or row[0] == BAD
        started = time.monotonic()
    if any_bad:
        sys.exit(1)


if __name__ == "__main__":
    main()
