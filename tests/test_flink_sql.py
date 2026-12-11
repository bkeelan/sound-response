"""flink-sql: statement splitting, mutation confirmation, cleanup of running statements, paging, secrets."""

import pytest

from scripts import flink_sql
from scripts.flink_sql import FlinkApi, is_mutating, parse_set, render, run_file, split_statements

FAKE_SECRET = "s3cr3t-flink-secret"
BASE = "https://flink.example/sql/v1/organizations/o/environments/env/statements"


class Resp:
    def __init__(self, body, status_code=200):
        self.body = body
        self.status_code = status_code
        self.text = str(body)

    def json(self):
        return self.body


class FakeSession:
    """Scripted Flink REST API: `phases` maps a statement's n-th status read to a status body."""

    def __init__(self, phases=None, pages=None, columns=("c",), fail_pages=False):
        self.posted = []
        self.deleted = []
        self.phases = phases or {}
        self.pages = list(pages or [])
        self.columns = columns
        self.fail_pages = fail_pages
        self.polls = {}

    def post(self, url, json=None, **kw):
        self.posted.append(json)
        return Resp({})

    def delete(self, url, **kw):
        self.deleted.append(url.rsplit("/", 1)[1])
        return Resp({})

    def get(self, url, **kw):
        if url.endswith("/exceptions"):
            return Resp({"data": [{"message": "boom"}]})
        if "/results" in url or url.startswith("page:"):
            if self.fail_pages:
                raise KeyboardInterrupt
            return Resp(self.pages.pop(0) if self.pages else {"results": {"data": []}, "metadata": {}})
        name = url.rsplit("/", 1)[1]
        n = self.polls[name] = self.polls.get(name, 0) + 1
        phase = self.phases.get(name, "COMPLETED")
        if isinstance(phase, list):
            phase = phase[min(n - 1, len(phase) - 1)]
        body = {"status": {"phase": phase, "traits": {"schema": {"columns": [{"name": c} for c in self.columns]}}}}
        if phase == "FAILED":
            body["status"]["detail"] = "table not found"
        return Resp(body)


def api(session):
    return FlinkApi(session, BASE, ("key", FAKE_SECRET), "lfcp-1", {"sql.current-catalog": "cat"})


def run(session, text, **kw):
    kw.setdefault("poll", 0)
    kw.setdefault("timeout", 0.2)
    return run_file(api(session), text, stamp=1, **kw)


def test_split_respects_quotes_comments_and_escapes():
    text = (
        "SELECT 'a;b' AS x, 'it''s; ok'; -- trailing; comment\n"
        'SELECT `we;ird` FROM "t;x"; /* skip; this */ SELECT 3;\n'
        "-- only a comment;\n"
        "SELECT 4"
    )
    assert split_statements(text) == [
        "SELECT 'a;b' AS x, 'it''s; ok'",
        '-- trailing; comment\nSELECT `we;ird` FROM "t;x"',
        "/* skip; this */ SELECT 3",
        "-- only a comment;\nSELECT 4",
    ]


def test_set_and_classification():
    assert parse_set("SET 'sql.snapshot.mode' = 'now'") == ("sql.snapshot.mode", "now")
    assert parse_set("SELECT 1") is None
    assert is_mutating("-- hi\n create table t (a int)")
    assert is_mutating("INSERT INTO t SELECT 1")
    assert not is_mutating("SELECT 'CREATE'")


def test_set_applies_to_later_statements_and_names_have_prefix():
    s = FakeSession()
    assert run(s, "SELECT 1; SET 'k' = 'v'; SELECT 2;") == 0
    first, second = s.posted
    assert "k" not in first["spec"]["properties"]
    assert second["spec"]["properties"]["k"] == "v"
    assert second["spec"]["properties"]["sql.current-catalog"] == "cat"
    assert [p["name"] for p in s.posted] == ["cli-1-1", "cli-1-2"]


def test_mutation_needs_confirmation():
    s = FakeSession()
    assert run(s, "DROP TABLE t;", ask=lambda _: "n") == 1
    assert s.posted == []
    assert run(s, "DROP TABLE t;", ask=lambda _: "y") == 0
    assert len(s.posted) == 1
    s2 = FakeSession()
    assert run(s2, "DROP TABLE t;", yes=True, ask=lambda _: pytest.fail("asked")) == 0
    s3 = FakeSession()
    run(s3, "SELECT 1;", ask=lambda _: pytest.fail("asked for a SELECT"))


def test_running_statement_is_deleted(capsys):
    s = FakeSession(phases={"cli-1-1": "RUNNING"}, pages=[{"results": {"data": [{"op": 0, "row": [1]}]}}])
    assert run(s, "SELECT * FROM t;") == 0
    assert s.deleted == ["cli-1-1"]
    assert "stopped and deleted cli-1-1" in capsys.readouterr().out


def test_finished_statement_is_not_deleted():
    s = FakeSession()
    run(s, "SELECT 1;")
    assert s.deleted == []


def test_running_statement_deleted_on_keyboard_interrupt():
    s = FakeSession(phases={"cli-1-1": "RUNNING"}, fail_pages=True)
    with pytest.raises(KeyboardInterrupt):
        run(s, "SELECT * FROM t;")
    assert s.deleted == ["cli-1-1"]


def test_failed_statement_prints_detail_and_stops_file(capsys):
    s = FakeSession(phases={"cli-1-1": "FAILED"})
    assert run(s, "SELECT 1; SELECT 2;") == 1
    out = capsys.readouterr().out
    assert "table not found" in out and "exception: boom" in out
    assert len(s.posted) == 1


def test_results_follow_next_links_and_cap():
    pages = [
        {"results": {"data": [{"op": 0, "row": ["a"]}, {"op": 0, "row": ["b"]}]}, "metadata": {"next": "page:2"}},
        {"results": {"data": [{"op": 0, "row": ["c"]}]}, "metadata": {}},
    ]
    s = FakeSession(pages=list(pages))
    rows = list(flink_sql.fetch_rows(api(s), "n", 10, 1, 0))
    assert [r for _, r in rows] == [["a"], ["b"], ["c"]]
    s = FakeSession(pages=list(pages))
    assert len(list(flink_sql.fetch_rows(api(s), "n", 2, 1, 0))) == 2


def test_render_op_column_only_for_changelog_and_wide_rows():
    assert render(["a"], [(0, [1])], 80).splitlines()[0] == "a"
    assert render(["a"], [(0, [1]), (3, [1])], 80).splitlines()[0].startswith("op")
    wide = render(["a", "b"], [(0, ["x" * 50, "y" * 50])], 40)
    assert "a : " + "x" * 50 in wide


def test_secrets_never_printed(capsys):
    s = FakeSession(phases={"cli-1-1": "FAILED"})
    run(s, "SELECT 1;")
    assert FAKE_SECRET not in capsys.readouterr().out
    assert FAKE_SECRET not in repr(api(s))
