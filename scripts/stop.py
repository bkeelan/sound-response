"""Stop every RUNNING Flink statement in the deployment's environment (`uv run stop`).

Stopping, not deleting: `confluent flink statement stop` keeps the statement, so the pipeline can be
resumed. Statements that are already STOPPED, FAILED or COMPLETED are left alone, which makes the
command safe to run twice.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

from scripts import processes
from scripts import setup_rtce as rtce
from scripts.terraform import get_project_root

RUNNING = "RUNNING"
CLI_TIMEOUT = 60


class Deployment:
    """Environment, cluster, region and compute pool read from terraform/core state (no secrets)."""

    def __init__(self, root: Path) -> None:
        self.root = root
        creds_file = root / "credentials.env"  # only its location is used; core_infra reads terraform state
        self.infra = rtce.core_infra(creds_file)
        self.core = rtce._read_core_tf_outputs(creds_file)
        self.pool_id = str(self.core.get("confluent_flink_compute_pool_id", "")).strip()

    @property
    def scope(self) -> list[str]:
        return rtce._flink_scope(self.infra)


def run_cli(args: list[str]) -> subprocess.CompletedProcess:
    """The single seam through which stop and status touch the Confluent CLI; tests replace it.

    Output is captured, so a CLI prompt (an expired login, a missing API key) would be invisible and
    wait out the timeout; with no stdin it fails at once instead. A timeout becomes a failed result
    rather than an exception so one slow check doesn't abort the rest.
    """
    try:
        return subprocess.run(
            [processes.exe("confluent"), *args],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=CLI_TIMEOUT,
            encoding="utf-8",
            errors="replace",
        )
    except subprocess.TimeoutExpired:
        return subprocess.CompletedProcess(
            args, 124, "", f"confluent {' '.join(args[:3])} timed out after {CLI_TIMEOUT}s"
        )


def json_from(stdout: str):
    # The CLI can print a notice before the JSON (see credentials.generate_confluent_api_keys).
    starts = [i for i in (stdout.find("["), stdout.find("{")) if i >= 0]
    return json.loads(stdout[min(starts) :]) if starts else []


def statement_phase(item: dict) -> str:
    """A statement's phase, upper-cased. Accepts a plain `status` string or a nested `status.phase`."""
    status = item.get("status", item.get("phase", ""))
    if isinstance(status, dict):
        status = status.get("phase", "")
    return str(status or "UNKNOWN").upper()


def list_statements(dep: Deployment) -> list[dict]:
    """Every statement in the environment as {name, phase}. Raises RuntimeError if the CLI fails."""
    result = run_cli(["flink", "statement", "list", *dep.scope, "-o", "json"])
    if result.returncode != 0:
        raise RuntimeError((result.stderr or result.stdout).strip() or "confluent flink statement list failed")
    return [{"name": str(i.get("name", "")), "phase": statement_phase(i)} for i in json_from(result.stdout)]


def stop_running(dep: Deployment) -> tuple[list[str], list[str]]:
    """Stop each RUNNING statement. Returns (stopped names, problems)."""
    stopped, problems = [], []
    for statement in list_statements(dep):
        if statement["phase"] != RUNNING:
            continue
        result = run_cli(["flink", "statement", "stop", statement["name"], *dep.scope])
        if result.returncode == 0:
            stopped.append(statement["name"])
            print(f"  stopped {statement['name']}")
        else:
            problems.append(f"{statement['name']}: {(result.stderr or result.stdout).strip()}")
    return stopped, problems


def main() -> None:
    dep = Deployment(get_project_root())
    if not dep.infra:
        sys.exit("No deployment found (terraform/core has no state), so there is nothing to stop. Run `uv run deploy`.")
    print(f"Stopping RUNNING Flink statements in {dep.infra['env_id']} ({dep.infra['region']})...")
    try:
        stopped, problems = stop_running(dep)
    except (RuntimeError, ValueError) as e:
        sys.exit(f"Could not list Flink statements: {e}")
    if problems:
        print("\nCould not stop:")
        for problem in problems:
            print(f"  ✗ {problem}")
        print(f"\nStopped {len(stopped)}; {len(problems)} failed.")
        sys.exit(1)
    if not stopped:
        print("Nothing running.")
    else:
        print(f"\nStopped {len(stopped)} statement(s).")


if __name__ == "__main__":
    main()
