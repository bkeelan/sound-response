import copy
import json
from pathlib import Path

import pytest

from scripts import hazard_ingest as hi

FIXTURES = Path(__file__).parent / "fixtures"
USGS = FIXTURES / "usgs-all-hour.json"
NWS = FIXTURES / "nws-alerts-wa.json"
NWS_REMOVED = FIXTURES / "nws-alerts-wa-one-removed.json"


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


class ListSink:
    def __init__(self):
        self.rows = []

    def write(self, topic, key, value):
        self.rows.append((topic, key, value))

    def flush(self):
        pass


class DictFetcher:
    def __init__(self, **docs):
        self.docs = docs

    def fetch(self, source):
        if isinstance(self.docs[source], Exception):
            raise self.docs[source]
        return self.docs[source]


def poller(sink, usgs=None, nws=None, state=None):
    fetcher = DictFetcher(USGS=usgs or load(USGS), NWS=nws or load(NWS))
    return hi.Poller(fetcher, sink, state, clock=lambda: 1_700_000_000.0), fetcher


def test_first_poll_emits_every_feature_once():
    sink = ListSink()
    p, _ = poller(sink)
    assert p.poll_once() == len(load(USGS)["features"]) + len(load(NWS)["features"])
    assert [r[1] for r in sink.rows] == [f["id"] for f in load(USGS)["features"]] + [
        f["id"] for f in load(NWS)["features"]
    ]
    topic, key, value = sink.rows[0]
    assert (topic, value["source"], value["fetched_at"]) == ("hazard_raw", "USGS", 1_700_000_000_000)
    assert json.loads(value["payload"])["id"] == key
    assert sink.rows[-1][2]["source"] == "NWS"


def test_same_feed_twice_emits_nothing_new():
    sink = ListSink()
    p, _ = poller(sink)
    p.poll_once()
    count = len(sink.rows)
    assert p.poll_once() == 0
    assert len(sink.rows) == count


def test_changed_updated_reemits_one_quake():
    sink = ListSink()
    usgs = load(USGS)
    p, fetcher = poller(sink, usgs=usgs)
    p.poll_once()
    count = len(sink.rows)
    changed = copy.deepcopy(usgs)
    changed["features"][0]["properties"]["updated"] += 1000
    fetcher.docs["USGS"] = changed
    assert p.poll_once() == 1
    assert sink.rows[count][1] == usgs["features"][0]["id"]


def test_removed_alert_emits_one_expiry_row():
    sink = ListSink()
    p, fetcher = poller(sink)
    p.poll_once()
    count = len(sink.rows)
    removed_id = load(NWS)["features"][-1]["id"]
    fetcher.docs["NWS"] = load(NWS_REMOVED)
    assert p.poll_once() == 1
    _, key, value = sink.rows[count]
    assert key == removed_id
    assert value["source"] == "NWS"
    assert json.loads(value["payload"]) == {"id": removed_id, "type": "expiry"}
    assert p.poll_once() == 0  # expiry is emitted once


def test_quake_leaving_window_expires():
    sink = ListSink()
    usgs = load(USGS)
    p, _ = poller(sink, usgs=usgs)
    p.poll_once()
    gone = usgs["features"].pop(0)["id"]
    assert p.poll_once() == 1
    assert json.loads(sink.rows[-1][2]["payload"]) == {"id": gone, "type": "expiry"}


def test_failed_fetch_does_not_expire_anything():
    sink = ListSink()
    p, fetcher = poller(sink)
    p.poll_once()
    count = len(sink.rows)
    fetcher.docs["USGS"] = hi.FetchError("boom")
    assert p.poll_once() == 0
    assert len(sink.rows) == count


def test_state_survives_restart(tmp_path):
    state = tmp_path / "sub" / "state.json"
    first = ListSink()
    poller(first, state=state)[0].poll_once()
    second = ListSink()
    assert poller(second, state=state)[0].poll_once() == 0
    assert second.rows == []


def test_once_dry_run_writes_jsonl(tmp_path):
    out = tmp_path / "out"
    hi.main(["--once", "--dry-run", str(out), "--replay", str(USGS), str(NWS), "--clock", "2026-12-10T00:00:00Z"])
    lines = (out / "hazard_raw.jsonl").read_text(encoding="utf-8").splitlines()
    rows = [json.loads(line) for line in lines]
    assert len(rows) == len(load(USGS)["features"]) + len(load(NWS)["features"])
    assert {r["value"]["source"] for r in rows} == {"USGS", "NWS"}
    assert rows[0]["value"]["fetched_at"] == 1_796_860_800_000


@pytest.mark.parametrize("value", ["29", "0", "-5", "abc"])
def test_interval_below_minimum_rejected(value):
    with pytest.raises(SystemExit):
        hi.parse_args(["--interval", value])


def test_interval_minimum_accepted():
    assert hi.parse_args(["--interval", "30"]).interval == 30
