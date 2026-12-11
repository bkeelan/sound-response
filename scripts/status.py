"""Read-only health report for a deployment (`uv run status`).

Every check is a `list`/`describe` call; nothing here runs, stops or changes anything. A component
whose check has no confirmed CLI subcommand reports "? unknown" instead of a guess.

Expected names come from terraform/sound-response outputs (`source_topics`, `served_topics`) so they
are not copied here; docs/data-model.md is the contract those outputs implement.
"""

from __future__ import annotations

import sys
from collections import Counter

from scripts import setup_rtce as rtce
from scripts.stop import Deployment, json_from, list_statements, run_cli
from scripts.terraform import get_project_root

OK, BAD, UNKNOWN = "✓", "✗", "?"

Row = tuple[str, str, str]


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
    counts = Counter(s["phase"] for s in statements)
    failed = [s["name"] for s in statements if s["phase"] == "FAILED"]
    detail = f"{counts['RUNNING']} RUNNING, {counts['STOPPED']} STOPPED, {counts['FAILED']} FAILED"
    if failed:
        detail += f" ({', '.join(failed)})"
    return (BAD if failed or not statements else OK, "flink statements", detail)


def check_lightning(dep: Deployment, served: list[str]) -> Row:
    if not served:
        return (UNKNOWN, "lightning tables", "unknown: no served_topics output")
    key = str(dep.core.get("rtce_global_api_key", ""))
    secret = str(dep.core.get("rtce_global_api_secret", ""))
    phases = rtce.rtce_topic_phases(key, secret, dep.infra)
    bad = [f"{t} ({phases.get(t, 'MISSING')})" for t in served if phases.get(t) != "ACTIVE"]
    detail = f"{len(served) - len(bad)}/{len(served)} ACTIVE" + (f", not ready: {', '.join(bad)}" if bad else "")
    return (BAD if bad else OK, "lightning tables", detail)


def check_connection(dep: Deployment) -> Row:
    return (OK if rtce.agent_connection_exists(dep.infra) else BAD, "RTCE connection", rtce.AGENT_CONNECTION)


def check_agents() -> Row:
    # `confluent flink --help` lists no agent subcommand, so there is nothing safe to call.
    return (UNKNOWN, "agents", "unknown: no confluent CLI subcommand lists Flink agents")


def collect(dep: Deployment) -> list[Row]:
    outputs = rtce._read_terraform_outputs(dep.root / "terraform" / "sound-response" / "terraform.tfstate")
    return [
        check_environment(dep),
        check_cluster(dep),
        check_compute_pool(dep),
        check_source_topics(dep, outputs.get("source_topics") or []),
        check_statements(dep),
        check_lightning(dep, outputs.get("served_topics") or []),
        check_connection(dep),
        check_agents(),
    ]


def render(rows: list[Row]) -> str:
    return "\n".join(f"{mark} {label:<18}{detail}" for mark, label, detail in rows)


def main() -> None:
    dep = Deployment(get_project_root())
    if not dep.infra:
        sys.exit(f"{BAD} no deployment: terraform/core has no state. Run `uv run deploy`.")
    rows = collect(dep)
    print(render(rows))
    if any(mark == BAD for mark, _, _ in rows):
        sys.exit(1)


if __name__ == "__main__":
    main()
