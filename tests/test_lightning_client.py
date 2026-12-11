"""Lightning client: dedupe, the fake's query shapes, the cache TTL, 202 follow-up and 429."""

import json

import pytest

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


def write(tmp_path, table, rows):
    (tmp_path / f"{table}.jsonl").write_text(
        "".join(json.dumps({"key": k, "value": v}) + "\n" for k, v in rows), encoding="utf-8"
    )


def test_dedupe_latest_keeps_newest_version_and_first_on_tie():
    rows = [
        {"key": "a", "as_of": "2026-01-01T00:00:02Z", "v": 2},
        {"key": "a", "as_of": "2026-01-01T00:00:01Z", "v": 1},
        {"key": "b", "as_of": "2026-01-01T00:00:01Z", "v": "x"},
        {"key": "b", "as_of": "2026-01-01T00:00:01Z", "v": "y"},
    ]
    out = {r["key"]: r["v"] for r in dedupe_latest(rows, "key", "as_of")}
    assert out == {"a": 2, "b": "x"}  # rows arrive newest first, so the first of a tie is the newer version


def test_select_quotes_reserved_words_and_caps_limit():
    sql = select("crews", [("type", "=", "MEDICAL"), ("key", ">", "it's")], ("as_of", "desc"), 500)
    assert sql == (
        "SELECT * FROM `crews` WHERE \"type\" = 'MEDICAL' AND \"key\" > 'it''s' ORDER BY \"as_of\" DESC LIMIT 200"
    )


def test_fake_where_order_limit_and_tombstones(tmp_path):
    write(
        tmp_path,
        "crews",
        [("C-1", {"lat": 1.5, "n": 3}), ("C-2", {"lat": 2.5, "n": 1}), ("C-3", None), ("C-4", {"lat": 3.5, "n": 2})],
    )
    fake = FakeLightning(tmp_path)
    rows = fake.query(select("crews", [("lat", ">", 2.0)], ("n", "ASC"), 1))
    assert [r["key"] for r in rows] == ["C-2"]
    assert [r["key"] for r in fake.query(select("crews", [("key", "=", "C-4")]))] == ["C-4"]
    assert len(fake.query(select("crews", limit=200))) == 3
    with pytest.raises(TableNotFound):
        fake.query(select("dispatches"))
    with pytest.raises(LightningError):
        fake.query("SELECT COUNT(*) FROM `crews`")


def test_fake_facility_state_falls_back_to_ok_facilities(tmp_path):
    write(tmp_path, "facilities", [("F-1", {"name": "Alder Depot", "as_of": "t"})])
    row = FakeLightning(tmp_path).query(select("facility_state"))[0]
    assert (row["key"], row["risk"], row["is_drill"]) == ("F-1", "OK", False)


def test_cache_serves_within_ttl_and_refreshes_after():
    class Counting:
        calls = 0

        def query(self, sql, max_rows=200):
            self.calls += 1
            return [{"n": self.calls}]

    now = [0.0]
    backend = Counting()
    cache = CachedLightning(backend, ttl=3.0, clock=lambda: now[0])
    assert cache.query("q") == cache.query("q") == [{"n": 1}]
    now[0] = 2.9
    cache.query("q")
    assert backend.calls == 1
    now[0] = 3.1
    assert cache.query("q") == [{"n": 2}]
    cache.query("other")
    assert backend.calls == 3


def test_cache_serves_stale_rows_when_backend_fails():
    class Flaky:
        fail = False

        def query(self, sql, max_rows=200):
            if self.fail:
                raise RateLimited("429", 429)
            return [{"ok": 1}]

    now = [0.0]
    backend = Flaky()
    cache = CachedLightning(backend, ttl=3.0, clock=lambda: now[0])
    cache.query("q")
    backend.fail, now[0] = True, 10.0
    assert cache.query("q") == [{"ok": 1}]
    now[0] = 100.0
    with pytest.raises(RateLimited):
        cache.query("q")


class Resp:
    def __init__(self, status, body=None, headers=None, text=""):
        self.status_code, self._body, self.headers, self.text = status, body, headers or {}, text or json.dumps(body)

    def json(self):
        return self._body


class Session:
    def __init__(self, posts, gets=()):
        self.posts, self.gets, self.post_urls, self.get_urls = list(posts), list(gets), [], []

    def post(self, url, **kw):
        self.post_urls.append(url)
        return self.posts.pop(0)

    def get(self, url, **kw):
        self.get_urls.append((url, kw))
        return self.gets.pop(0)


def ok(rows, types=("VARCHAR", "INT", "BOOLEAN")):
    cols = [{"name": n, "type": {"type": t}} for n, t in zip(("NAME", "N", "FLAG"), types, strict=False)]
    return Resp(200, {"result": {"schema": {"columns": cols}, "data": rows}})


def client(session):
    return LightningClient("https://sql.example", "k", "s", "env-1", "lkc-1", session=session)


def test_client_falls_back_to_alpha_path_and_remembers_it():
    session = Session([Resp(404, {}, text="not found"), ok([["a", "3", "true"]]), ok([])])
    c = client(session)
    assert c.query("q") == [{"name": "a", "n": 3, "flag": True}]
    c.query("q")
    assert session.post_urls == [
        "https://sql.example/query/v1",
        "https://sql.example/query/v1alpha1",
        "https://sql.example/query/v1alpha1",
    ]


def test_client_does_not_fall_back_on_table_not_available_404():
    session = Session([Resp(404, {"errors": [{"detail": "still being set up"}]})])
    with pytest.raises(TableNotFound):
        client(session).query("q")
    assert len(session.post_urls) == 1


def test_client_follows_202_download_url_once_without_auth():
    accepted = Resp(
        202,
        {
            "result": {
                "statement_id": "s1",
                "result_urls": ["https://s3.example/r"],
                "schema": {"columns": [{"name": "N", "type": {"type": "INT"}}]},
            }
        },
    )
    download = Resp(200, {"data": [["7"]]})
    session = Session([accepted], [download])
    assert client(session).query("q") == [{"n": 7}]
    url, kw = session.get_urls[0]
    assert url == "https://s3.example/r" and "auth" not in kw


def test_client_429_names_retry_after():
    session = Session([Resp(429, {}, headers={"Retry-After": "12"}, text="slow down")])
    with pytest.raises(RateLimited, match="retry after 12"):
        client(session).query("q")
