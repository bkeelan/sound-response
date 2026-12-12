"""`uv run stop` and `uv run status` against a fake Confluent CLI."""

import json
import subprocess
import sys

import pytest

from scripts import setup_rtce, status, stop

INFRA = {"org_id": "org-1", "env_id": "env-abc", "cluster_id": "lkc-123", "region": "us-west-2"}
MUTATING = {"stop", "create", "update", "delete", "use", "resume"}


def _statements(**phases):
    return json.dumps([{"name": name, "status": phase} for name, phase in phases.items()])


class FakeCli:
    def __init__(self, statements="[]", fail=()):
        self.statements = statements
        self.fail = set(fail)
        self.calls: list[list[str]] = []

    def __call__(self, args):
        self.calls.append(list(args))
        if args[:3] == ["flink", "statement", "list"]:
            return subprocess.CompletedProcess(args, 0, self.statements, "")
        if args[:3] == ["flink", "statement", "stop"] and args[3] in self.fail:
            return subprocess.CompletedProcess(args, 1, "", "boom")
        if args[:3] == ["flink", "compute-pool", "list"]:
            return subprocess.CompletedProcess(args, 0, '[{"id": "lfcp-1"}]', "")
        if args[:3] == ["kafka", "topic", "list"]:
            return subprocess.CompletedProcess(args, 0, '[{"name": "facilities"}, {"name": "crews"}]', "")
        return subprocess.CompletedProcess(args, 0, "{}", "")

    @property
    def stopped(self):
        return [c[3] for c in self.calls if c[:3] == ["flink", "statement", "stop"]]


@pytest.fixture
def dep(tmp_path):
    d = stop.Deployment.__new__(stop.Deployment)
    d.root, d.infra, d.pool_id = tmp_path, INFRA, "lfcp-1"
    d.core = {"rtce_global_api_key": "k", "rtce_global_api_secret": "s"}
    return d


def _run_stop(monkeypatch, dep, cli, capsys):
    monkeypatch.setattr(stop, "run_cli", cli)
    monkeypatch.setattr(stop, "Deployment", lambda root: dep)
    monkeypatch.setattr(stop, "get_project_root", lambda: dep.root)
    stop.main()
    return capsys.readouterr().out


def test_stop_with_nothing_running_says_so(monkeypatch, dep, capsys):
    cli = FakeCli(_statements(a="STOPPED"))
    out = _run_stop(monkeypatch, dep, cli, capsys)
    assert "Nothing running." in out
    assert cli.stopped == []


def test_stop_stops_each_running_statement_in_scope(monkeypatch, dep, capsys):
    cli = FakeCli(_statements(a="RUNNING", b="RUNNING"))
    out = _run_stop(monkeypatch, dep, cli, capsys)
    assert cli.stopped == ["a", "b"]
    assert "stopped a" in out and "stopped b" in out
    assert "Stopped 2 statement(s)." in out
    stop_call = next(c for c in cli.calls if c[:3] == ["flink", "statement", "stop"])
    assert stop_call[4:] == ["--cloud", "aws", "--region", "us-west-2", "--environment", "env-abc"]


def test_stop_skips_stopped_failed_and_completed(monkeypatch, dep, capsys):
    cli = FakeCli(_statements(a="STOPPED", b="FAILED", c="COMPLETED", d="RUNNING"))
    _run_stop(monkeypatch, dep, cli, capsys)
    assert cli.stopped == ["d"]


def test_stop_reports_a_failed_stop_and_exits_nonzero(monkeypatch, dep, capsys):
    cli = FakeCli(_statements(a="RUNNING", b="RUNNING"), fail={"a"})
    with pytest.raises(SystemExit) as exit_info:
        _run_stop(monkeypatch, dep, cli, capsys)
    assert exit_info.value.code == 1
    assert cli.stopped == ["a", "b"]


def _status_rows(monkeypatch, dep, cli, phases):
    monkeypatch.setattr(stop, "run_cli", cli)
    monkeypatch.setattr(status, "run_cli", cli)
    monkeypatch.setattr(setup_rtce, "rtce_topic_phases", lambda k, s, i: phases)
    monkeypatch.setattr(setup_rtce, "agent_connection_exists", lambda infra: True)
    (dep.root / "terraform" / "sound-response").mkdir(parents=True)
    state = {
        "outputs": {
            "source_topics": {"value": ["facilities", "crews", "decisions"]},
            "served_topics": {"value": ["facilities", "crews"]},
        }
    }
    (dep.root / "terraform" / "sound-response" / "terraform.tfstate").write_text(json.dumps(state), encoding="utf-8")
    return status.collect(dep)


def test_status_renders_a_mix(monkeypatch, dep):
    cli = FakeCli(_statements(**{"sound-a": "RUNNING", "sound-b": "STOPPED", "sound-c": "FAILED"}))
    rows = _status_rows(monkeypatch, dep, cli, {"facilities": "ACTIVE", "crews": "FAILED"})
    text = status.render(rows)
    assert "✓ environment" in text
    assert "✓ cluster" in text
    assert "✓ compute pool" in text
    assert "✗ source topics     2/3, missing: decisions" in text
    assert "✗ flink statements  1 RUNNING, 1 STOPPED, 1 FAILED (sound-c)" in text
    assert "✗ lightning tables  1/2 ACTIVE, not ready: crews (FAILED)" in text
    assert "✓ RTCE connection" in text
    assert "? agents" in text and "unknown" in text


def test_status_all_green(monkeypatch, dep):
    cli = FakeCli(_statements(**{"sound-a": "RUNNING"}))
    monkeypatch.setattr(FakeCli, "__call__", FakeCli.__call__)
    rows = _status_rows(monkeypatch, dep, cli, {"facilities": "ACTIVE", "crews": "ACTIVE"})
    marks = {label: mark for mark, label, _ in rows}
    assert marks["flink statements"] == "✓"
    assert marks["lightning tables"] == "✓"


def test_status_issues_only_read_only_subcommands(monkeypatch, dep):
    cli = FakeCli(_statements(a="RUNNING", b="FAILED"))
    _status_rows(monkeypatch, dep, cli, {})
    assert cli.calls
    for call in cli.calls:
        assert MUTATING.isdisjoint(call[:4]), call
        assert call[-3] == "-o" or call[1] in {"describe", "list"} or call[2] in {"describe", "list"}, call


def test_entry_points_are_registered():
    text = (stop.__file__.rsplit("scripts", 1)[0] + "pyproject.toml").replace("\\", "/")
    content = open(text, encoding="utf-8").read()
    assert 'stop = "scripts.stop:main"' in content
    assert 'status = "scripts.status:main"' in content
    assert sys.version_info >= (3, 10)


def test_status_counts_every_statement_phase(monkeypatch, dep):
    cli = FakeCli(
        _statements(**{"sound-a": "RUNNING", "sound-b": "COMPLETED", "sound-c": "COMPLETED", "sound-d": "DEGRADED"})
    )
    rows = _status_rows(monkeypatch, dep, cli, {"facilities": "ACTIVE", "crews": "ACTIVE"})
    detail = next(d for _, label, d in rows if label == "flink statements")
    assert detail == "1 RUNNING, 0 STOPPED, 0 FAILED, 2 COMPLETED, 1 DEGRADED"


def _statement_row(monkeypatch, dep, **phases):
    rows = _status_rows(monkeypatch, dep, FakeCli(_statements(**phases)), {"facilities": "ACTIVE", "crews": "ACTIVE"})
    return next((m, d) for m, label, d in rows if label == "flink statements")


def test_status_pipeline_failed_statement_fails_the_row(monkeypatch, dep):
    mark, detail = _statement_row(monkeypatch, dep, **{"sound-a": "RUNNING", "sound-b": "FAILED"})
    assert mark == "✗" and "(sound-b)" in detail


def test_status_non_pipeline_failed_statement_only_notes(monkeypatch, dep):
    mark, detail = _statement_row(monkeypatch, dep, **{"sound-a": "RUNNING", "workspace-x": "FAILED"})
    assert mark == "✓"
    assert detail.startswith("1 RUNNING, 0 STOPPED, 0 FAILED")
    assert "note: 1 FAILED outside the pipeline (workspace-x)" in detail


def test_status_mixed_failures_fail_on_pipeline_and_note_the_rest(monkeypatch, dep):
    mark, detail = _statement_row(monkeypatch, dep, **{"sound-a": "FAILED", "spike-1": "FAILED"})
    assert mark == "✗"
    assert "1 FAILED (sound-a)" in detail and "outside the pipeline (spike-1)" in detail


def test_status_empty_lightning_listing_is_not_reported_as_missing_tables(monkeypatch, dep):
    rows = _status_rows(monkeypatch, dep, FakeCli(_statements(a="RUNNING")), {})
    mark, _, detail = next(r for r in rows if r[1] == "lightning tables")
    assert mark == "✗"
    assert "none listed" in detail and "MISSING" not in detail


def test_status_main_prints_each_row_with_its_time(monkeypatch, dep, capsys):
    cli = FakeCli(_statements(a="RUNNING"))
    _status_rows(monkeypatch, dep, cli, {"facilities": "ACTIVE", "crews": "ACTIVE"})
    monkeypatch.setattr(status, "Deployment", lambda root: dep)
    monkeypatch.setattr(status, "get_project_root", lambda: dep.root)
    with pytest.raises(SystemExit):  # the fixture's source topics are one short
        status.main()
    lines = capsys.readouterr().out.splitlines()
    assert lines[0].startswith("Checking env-abc in us-west-2")
    assert lines[1].startswith("✓ environment") and lines[1].endswith("s]")
    assert len(lines) == 9


def test_run_cli_turns_a_timeout_into_a_failed_result(monkeypatch):
    def hang(*args, **kwargs):
        raise subprocess.TimeoutExpired(cmd="confluent", timeout=kwargs["timeout"])

    monkeypatch.setattr(stop.subprocess, "run", hang)
    result = stop.run_cli(["kafka", "topic", "list"])
    assert result.returncode == 124
    assert "timed out" in result.stderr
