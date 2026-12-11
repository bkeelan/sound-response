"""The console page in headless Chromium against FakeLightning: what the operator sees, not just what the API returns.

Playwright is not a project dependency, so a plain `uv run pytest` skips this file. Run it with:

    uv run --with playwright pytest tests/test_console_browser.py
    (first time only: uv run --with playwright playwright install chromium)

The page loads Leaflet from unpkg, so the browser needs the network. Screenshots land in tmp/browser-screenshots/
for a human look; the assertions read the DOM.
"""

import json
import os
import socket
import threading
import time
from pathlib import Path
from urllib.parse import urlsplit

import pytest

from scripts import drill
from scripts.console import FakeSink, create_app
from scripts.lightning_client import CachedLightning, FakeLightning

sync_api = pytest.importorskip("playwright.sync_api")
uvicorn = pytest.importorskip("uvicorn")

SCREENSHOTS = Path(__file__).resolve().parent.parent / "tmp" / "browser-screenshots"
TILE_HOST = "tile.openstreetmap.org"  # map tiles are decoration; their failures are not the page's
AT = "2026-01-15T18:03:30.000Z"


def _dispatch(facility, n, *, status="OFFERED", superseded_by=None, at=AT, is_drill=True, shelter="S-02"):
    return (
        f"{facility}>Q1-O{n}",
        {
            "facility_id": facility,
            "event_id": "Q1",
            "option_n": n,
            "crew_id": f"C-0{n}",
            "eta_min": 10 + n,
            "shelter_id": shelter,
            "reason": ("DRILL: " if is_drill else "") + f"option {n}",
            "status": status,
            "source": "SIMULATED" if is_drill else "NWS",
            "is_drill": is_drill,
            "recommended_at": at,
            "superseded_by": superseded_by,
        },
    )


FEED = [
    # A re-plan of a re-plan with one timestamp, written in the order the upserts land.
    _dispatch("F-1", 1),
    _dispatch("F-1", 2),
    _dispatch("F-1", 1, status="SUPERSEDED", superseded_by="F-1>Q1-O2"),
    _dispatch("F-1", 3),
    _dispatch("F-1", 2, status="SUPERSEDED", superseded_by="F-1>Q1-O3"),
    # A real-hazard card, older than F-1's, with no shelter.
    _dispatch("F-2", 1, at="2026-01-15T18:01:00.000Z", is_drill=False, shelter=None),
    # A card whose replacement is not in this poll.
    _dispatch("F-3", 1, status="SUPERSEDED", superseded_by="F-3>Q1-O9", at="2026-01-15T18:00:00.000Z"),
]


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def drill_dir(tmp_path_factory):
    out = tmp_path_factory.mktemp("browser-drill")
    args = ["--drill", "--dry-run", str(out), "--speed", "1000", "--seed", "42", "--now", "2026-01-15T18:00:00Z"]
    assert drill.main([*args, "--duration-min", "5"]) == 0
    return out


def _serve(directory):
    """The console in a thread of this process: each sandboxed command has its own loopback, so a server started
    by another command would be unreachable."""
    port = _free_port()
    app = create_app(CachedLightning(FakeLightning(directory), ttl=0), FakeSink(directory))
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 15
    while not server.started:
        if time.monotonic() > deadline:
            raise RuntimeError("console did not start")
        time.sleep(0.05)
    return server, thread, f"http://127.0.0.1:{port}/"


@pytest.fixture(scope="module")
def browser():
    launch = {}
    proxy_url = os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy")
    if proxy_url:
        # Chromium ignores credentials embedded in a proxy URL (the Claude Code sandbox sets one); pass them apart.
        u = urlsplit(proxy_url)
        launch["proxy"] = {
            "server": f"{u.scheme}://{u.hostname}:{u.port}",
            "username": u.username or "",
            "password": u.password or "",
            "bypass": "127.0.0.1,localhost",
        }
    if os.environ.get("SANDBOX_RUNTIME"):
        launch["args"] = ["--no-sandbox"]  # Chromium's own sandbox cannot start inside the Claude Code sandbox
    with sync_api.sync_playwright() as p:
        try:
            b = p.chromium.launch(**launch)
        except sync_api.Error as exc:
            pytest.skip(f"Chromium unavailable ({exc.message.splitlines()[0]}); run: playwright install chromium")
        yield b
        b.close()


@pytest.fixture
def open_console(browser, drill_dir, tmp_path):
    """Open the page on drill_dir plus the given dispatches rows; returns (page, problems)."""
    opened = []

    def _open(name, dispatches):
        directory = tmp_path / name
        directory.mkdir()
        for f in drill_dir.glob("*.jsonl"):
            (directory / f.name).write_bytes(f.read_bytes())
        if dispatches is not None:
            lines = "".join(json.dumps({"key": k, "value": v}) + "\n" for k, v in dispatches)
            (directory / "dispatches.jsonl").write_text(lines, encoding="utf-8")
        server, thread, url = _serve(directory)
        page = browser.new_page(viewport={"width": 1400, "height": 900})
        problems = []
        page.on("pageerror", lambda e: problems.append(f"script error: {e}"))
        page.on("requestfailed", lambda r: TILE_HOST in r.url or problems.append(f"failed: {r.url} {r.failure}"))
        page.on("response", lambda r: r.status < 400 or TILE_HOST in r.url or problems.append(f"{r.status}: {r.url}"))
        page.goto(url)
        page.wait_for_function("document.querySelector('#status').textContent.startsWith('updated')", timeout=20000)
        opened.append((page, server, thread, name))
        return page, problems

    yield _open
    SCREENSHOTS.mkdir(parents=True, exist_ok=True)
    for page, server, thread, name in opened:
        page.screenshot(path=str(SCREENSHOTS / f"{name}.png"))
        page.close()
        server.should_exit = True
        thread.join(timeout=5)


def _cards(page):
    return page.locator("#dispatches .card").evaluate_all(
        """cards => cards.map(c => ({
            id: c.id,
            superseded: c.classList.contains('superseded'),
            drill: !!c.querySelector('.drill-tag'),
            link: c.querySelector('a.replaced-by')?.getAttribute('href') ?? null,
            plain: c.querySelector('span.replaced-by')?.textContent ?? null,
            buttons: c.querySelectorAll('button').length,
            text: c.innerText,
        }))"""
    )


def test_feed_renders_replacements_above_and_marks_drill_rows(open_console):
    page, problems = open_console("feed", FEED)
    cards = _cards(page)
    assert [c["id"] for c in cards] == [
        "dispatch-F-1>Q1-O3",
        "dispatch-F-1>Q1-O2",
        "dispatch-F-1>Q1-O1",
        "dispatch-F-2>Q1-O1",
        "dispatch-F-3>Q1-O1",
    ]
    assert [c["superseded"] for c in cards] == [False, True, True, False, True]
    assert [c["drill"] for c in cards] == [True, True, True, False, True]
    assert [c["buttons"] for c in cards] == [2, 0, 0, 2, 0]  # Accept/Reject only on OFFERED cards
    assert "crew C-03, 13 min away" in cards[0]["text"] and "shelter S-02" in cards[0]["text"]
    assert "shelter" not in cards[3]["text"].split("\n")[1]  # no shelter row for the real-hazard card
    assert problems == []


def test_replaced_by_links_resolve_and_missing_targets_are_plain_text(open_console):
    page, problems = open_console("links", FEED)
    cards = {c["id"]: c for c in _cards(page)}
    for card in cards.values():
        if card["link"]:
            assert page.evaluate("h => !!document.getElementById(decodeURIComponent(h.slice(1)))", card["link"])
    assert cards["dispatch-F-1>Q1-O1"]["link"] == "#dispatch-F-1%3EQ1-O2"
    assert cards["dispatch-F-3>Q1-O1"]["link"] is None
    assert cards["dispatch-F-3>Q1-O1"]["plain"] == "replaced by F-3>Q1-O9"
    assert problems == []


def test_empty_feed_says_so_and_the_drill_banner_shows(open_console):
    page, problems = open_console("empty", None)
    assert page.locator("#dispatches .empty").inner_text() == "No dispatch recommendations yet."
    assert page.locator("#drill-banner").is_visible()
    assert problems == []
