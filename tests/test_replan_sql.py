"""Text-level rules for the shelter-full re-plan (sql/45-47) and for every statement that calls the agent.

Each rule records a behaviour measured in Confluent Cloud that a valid-looking statement would break silently."""

import re
from pathlib import Path

import pytest
import test_dispatch_parse as contract

ROOT = Path(__file__).resolve().parent.parent
SQL_DIR = ROOT / "terraform" / "sound-response" / "sql"
REPLAN = SQL_DIR / "47-insert-replanned-dispatches.sql"


def _code(path: Path) -> str:
    return re.sub(r"--[^\n]*", "", path.read_text(encoding="utf-8"))


def _agent_files() -> list[Path]:
    # Dispatch-reply rules only: the situation-report agent (sql/49) has its own reply format and parse test.
    return [p for p in sorted(SQL_DIR.glob("*.sql")) if "'dispatch_agent'" in _code(p)]


def test_no_insert_only_op_mapping_anywhere():
    # TO_CHANGELOG over an upsert table with only INSERT mapped emitted nothing; use the default mapping and
    # WHERE op = 'INSERT'. Mapping INSERT together with UPDATE_AFTER (43-insert-impacted-facilities) is fine.
    for path in sorted(SQL_DIR.glob("*.sql")):
        for mapped in re.findall(r"op_mapping\s*=>\s*MAP\s*\[\s*'([^']*)'", _code(path), re.I):
            assert {k.strip().upper() for k in mapped.split(",")} != {"INSERT"}, path.name


def test_agent_statements_include_the_replan():
    assert {p.name for p in _agent_files()} >= {"44-insert-dispatches.sql", REPLAN.name}


@pytest.mark.parametrize("path", _agent_files(), ids=lambda p: p.name)
def test_agent_statements_never_union_all(path):
    # Each UNION ALL branch over an AI_RUN_AGENT result is planned as its own agent run; fan out with UNNEST.
    code = _code(path)
    assert not re.search(r"\bUNION\s+ALL\b", code, re.I)
    assert re.search(r"CROSS\s+JOIN\s+UNNEST\s*\(\s*ARRAY\[", code, re.I)


@pytest.mark.parametrize("path", _agent_files(), ids=lambda p: p.name)
def test_agent_statements_use_the_contract_patterns(path):
    sql = _code(path)
    assert re.search(rf"REGEXP_EXTRACT\(\s*\w+\s*,\s*'{re.escape(contract.REPLY_LINE)}'\s*,\s*1\s*\)", sql)
    for pattern in contract.FIELD_PATTERNS:
        assert re.search(rf"REGEXP_EXTRACT\(\s*reply_line\s*,\s*'{re.escape(pattern)}'\s*,\s*1\s*\)", sql), pattern


def test_replan_reads_its_append_queue_and_uses_new_keys():
    sql = _code(REPLAN)
    assert re.search(r"FROM\s+replan_requests\b", sql)
    assert "TO_CHANGELOG" not in sql  # AI_RUN_AGENT reads the plain append table, the shape 44 runs
    assert "'SUPERSEDED'" in sql and "superseded_by" in sql
    queue = _code(SQL_DIR / "46-insert-replan-requests.sql")
    assert "|| '#R1' AS `key`" in queue and re.search(r"WHERE\s+op\s*=\s*'INSERT'", queue)
    # The stale detector must skip re-planned cards, or a re-plan naming a full shelter loops through 45 -> 47.
    stale = _code(SQL_DIR / "45-insert-stale-dispatches.sql")
    assert "|| '-O1'" in stale and "o1.status = 'OFFERED'" in stale


def test_replan_task_carries_the_drill_flag_and_the_full_shelter():
    sql = _code(REPLAN)
    assert "'; is_drill=', CASE WHEN f.is_drill THEN 'true' ELSE 'false' END" in sql
    assert "f.full_shelter_id" in sql and "f.stale_reason" in sql
