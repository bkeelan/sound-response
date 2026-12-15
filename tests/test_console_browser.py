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
from scripts.lightning_client import CachedLightning, FakeLightning, TimelineLightning

sync_api = pytest.importorskip("playwright.sync_api")
uvicorn = pytest.importorskip("uvicorn")

SCREENSHOTS = Path(__file__).resolve().parent.parent / "tmp" / "browser-screenshots"
TILE_HOST = "tile.openstreetmap.org"  # map tiles are decoration; their failures are not the page's
AT = "2026-01-15T18:03:30.000Z"
# The committed recording: HIGH facilities and two hazard rings, the case that used to break the first poll.
REPLAY = Path(__file__).resolve().parent.parent / "data" / "drill-replay"
TIMELINE = REPLAY.parent / "drill-timeline"  # the same drill, played forward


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


STATUS_LOG = """window.__statuses = [];
new MutationObserver(() => {
  const t = document.querySelector('#status')?.textContent, a = window.__statuses;
  if (t && a[a.length - 1] !== t) a.push(t);
}).observe(document, { subtree: true, childList: true, characterData: true });"""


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


def _serve(directory, fake=False, backend=None):
    """The console in a thread of this process: each sandboxed command has its own loopback, so a server started
    by another command would be unreachable."""
    port = _free_port()
    app = create_app(CachedLightning(backend or FakeLightning(directory), ttl=0), FakeSink(directory), fake=fake)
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

    def _open(name, dispatches, crews=(), base=None, fake=False, append=None, without=()):
        directory = tmp_path / name
        directory.mkdir()
        for f in (base or drill_dir).glob("*.jsonl"):
            if f.name not in without:
                (directory / f.name).write_bytes(f.read_bytes())
        if dispatches is not None:
            lines = "".join(json.dumps({"key": k, "value": v}) + "\n" for k, v in dispatches)
            (directory / "dispatches.jsonl").write_text(lines, encoding="utf-8")
        if crews:  # newer versions of existing crews: Lightning serves the latest as_of per key
            with (directory / "crews.jsonl").open("a", encoding="utf-8", newline="\n") as handle:
                for key, value in crews:
                    row = {"as_of": "2030-01-01 00:00:00.000000", **value}
                    handle.write(json.dumps({"key": key, "value": row}) + "\n")
        for filename, rows in (append or {}).items():  # extra rows on top of the copied tables
            with (directory / filename).open("a", encoding="utf-8", newline="\n") as handle:
                for key, value in rows:
                    handle.write(json.dumps({"key": key, "value": value}) + "\n")
        server, thread, url = _serve(directory, fake)
        page = browser.new_page(viewport={"width": 1400, "height": 900})
        problems = []
        # poll() catches its own errors and the next poll succeeds 5 s later, so only a record of every status text
        # shows what the first poll did.
        page.add_init_script(STATUS_LOG)
        page.on("pageerror", lambda e: problems.append(f"script error: {e}"))
        page.on("requestfailed", lambda r: TILE_HOST in r.url or problems.append(f"failed: {r.url} {r.failure}"))
        page.on("response", lambda r: r.status < 400 or TILE_HOST in r.url or problems.append(f"{r.status}: {r.url}"))
        page.goto(url)
        page.wait_for_function(
            "/^(Served live|Offline replay)/.test(document.querySelector('#status').textContent)", timeout=20000
        )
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
            why: c.querySelectorAll('.why').length,
            options: [...c.querySelectorAll('.option')].map(o => ({
                id: o.id,
                superseded: o.classList.contains('superseded'),
                label: o.querySelector('.opt-label').textContent,
                link: o.querySelector('a.replaced-by')?.getAttribute('href') ?? null,
                plain: o.querySelector('span.replaced-by')?.textContent ?? null,
                buttons: o.querySelectorAll('button').length,
            })),
            decide: c.querySelectorAll('.decide').length,
            text: c.innerText,
        }))"""
    )


def test_feed_groups_options_per_facility_and_marks_drill_cards(open_console):
    page, problems = open_console("feed", FEED)
    cards = _cards(page)
    # Open cards first (earliest recommendation first, no facility_state row to rank criticality), decided last.
    assert [c["id"] for c in cards] == ["card-F-2>Q1", "card-F-1>Q1", "card-F-3>Q1"]
    assert [c["superseded"] for c in cards] == [False, False, True]
    assert [c["drill"] for c in cards] == [False, True, True]
    assert [c["why"] for c in cards] == [1, 1, 1]  # one reason per card, not one per option
    f1 = cards[1]["options"]
    # Live options first; withdrawn ones are labelled as such rather than repeating Recommended/Alternate.
    assert [o["label"] for o in f1] == ["Option 3", "Withdrawn", "Withdrawn"]
    assert [o["superseded"] for o in f1] == [False, True, True]
    assert "Re-planned" in cards[1]["text"] and "Agent\u2019s reason:" in cards[1]["text"]
    assert [o["buttons"] for o in f1] == [0, 0, 0]  # decision controls are one row per card, not per option
    assert [c["decide"] for c in cards] == [1, 1, 0]  # none on a fully superseded card
    assert "Medical crew C-03, 13 min away" in cards[1]["text"]
    assert "shelter: Umber Community Shelter" in cards[1]["text"]
    assert "shelter" not in cards[0]["text"]  # the real-hazard card has no shelter
    assert problems == []


def test_replaced_by_links_resolve_and_missing_targets_are_plain_text(open_console):
    page, problems = open_console("links", FEED)
    options = {o["id"]: o for c in _cards(page) for o in c["options"]}
    for option in options.values():
        if option["link"]:
            assert page.evaluate("h => !!document.getElementById(decodeURIComponent(h.slice(1)))", option["link"])
    assert options["dispatch-F-1>Q1-O1"]["link"] == "#dispatch-F-1%3EQ1-O2"
    # Withdrawn rows sit in a closed <details>: not rendered, so read the text, not the rendered text.
    assert page.locator("[id='dispatch-F-1>Q1-O1'] a.replaced-by").text_content() == "Replaced by crew C-02 (re-plan)"
    assert options["dispatch-F-3>Q1-O1"]["link"] is None
    assert options["dispatch-F-3>Q1-O1"]["plain"] == "Replacement not shown"
    assert problems == []


def test_recording_a_decision_shows_sent_and_survives_the_redraw(open_console):
    page, problems = open_console("decide", FEED)
    card = page.locator("[id='card-F-2>Q1']")
    assert "Record decision:" in card.inner_text()  # real-hazard card: no DRILL suffix
    assert "offered" not in card.inner_text()  # an offer is the default state, not worth a word
    assert card.locator(".decide").count() == 1
    card.get_by_role("button", name="Accept recommended").click()
    page.wait_for_function("document.querySelector(\"[id='card-F-2>Q1'] .sent\")")
    page.evaluate("poll()")  # the 5 s redraw rebuilds every card
    assert "Recorded (not sent to crews): accept recommended crew" in card.inner_text()
    assert card.locator(".decide button").count() == 0
    assert "Record decision (DRILL):" in page.locator("[id='card-F-1>Q1']").inner_text()
    assert problems == []


def test_headline_strip_names_and_data_clock(open_console):
    page, problems = open_console("headline", None)
    tiles = page.locator("#headline .kpi").all_inner_texts()
    assert any("High-risk facilities" in t for t in tiles) and not any("NaN" in t for t in tiles)
    assert any("Awaiting decision" in t for t in tiles) and any("No recommendation yet" in t for t in tiles)
    assert "data as of" in page.locator("#status").inner_text()
    assert problems == []


def test_empty_feed_says_so_and_the_drill_banner_shows(open_console):
    page, problems = open_console("empty", None)
    assert page.locator("#dispatches .empty").inner_text() == "No agent recommendations yet."
    assert page.locator("#drill-banner").is_visible()
    assert problems == []


def test_a_crew_already_working_the_facility_closes_the_card_and_sorts_it_last(open_console):
    working = {"type": "UTILITY", "status": "EN_ROUTE", "lat": 47.2, "lon": -122.4, "assigned_facility_id": "F-2"}
    crews = [("C-01", working)]
    page, problems = open_console("working", FEED, crews)
    cards = _cards(page)
    assert [c["id"] for c in cards] == ["card-F-1>Q1", "card-F-2>Q1", "card-F-3>Q1"]  # handled F-2 drops below F-1
    assert "Crew en route" in cards[1]["text"] and cards[1]["decide"] == 0
    assert cards[0]["decide"] == 1
    assert problems == []


def test_a_crew_offered_on_two_cards_is_flagged_and_taken_after_an_accept(open_console):
    feed = [
        _dispatch("F-1", 1, at="2026-01-15T18:01:00.000Z"),
        _dispatch("F-2", 1, at="2026-01-15T18:02:00.000Z"),  # same crew C-01 on both
    ]
    page, problems = open_console("twice", feed)
    note = page.locator("[id='dispatch-F-1>Q1-O1'] .chip.offered")
    assert note.inner_text() == "Same crew also recommended at: F-2"
    assert note.get_attribute("title") == "Same crew also recommended at: F-2"
    page.locator("[id='card-F-1>Q1']").get_by_role("button", name="Accept recommended").click()
    page.wait_for_function("document.querySelector(\"[id='card-F-1>Q1'] .sent\")")
    # F-2's only crew is now taken, so it needs no decision: collapsed to its status line, the option row kept.
    assert "Crew taken" in page.locator("[id='card-F-2>Q1'] .status-line").inner_text()
    assert "crew taken" in page.locator("[id='dispatch-F-2>Q1-O1']").text_content()
    assert page.locator("[id='card-F-2>Q1'] .decide button").first.is_disabled()  # hidden by the collapse, still locked
    assert problems == []


def _facility_ids(directory, n):
    rows = [json.loads(line) for line in (directory / "facilities.jsonl").read_text(encoding="utf-8").splitlines()]
    return sorted(r["key"] for r in rows)[:n]


def _lines(page):
    """Which crews have a line to the focused facility, by kind, and where the offer lines end."""
    return page.evaluate(
        """() => ({
            ring: !!focusRing,
            offers: [...crewMarkers].filter(([, e]) => e.offer).map(([id]) => id).sort(),
            routes: [...crewMarkers].filter(([, e]) => e.route).map(([id]) => id).sort(),
            offerEnds: [...crewMarkers.values()].filter(e => e.offer).map(e => e.offer.getLatLngs()[1]),
        })"""
    )


def test_hovering_or_pinning_a_card_without_an_assigned_crew_still_shows_something(open_console):
    page, problems = open_console("offer-lines", [_dispatch("F-009", 1), _dispatch("F-009", 2)])
    facility = page.evaluate("(({lat, lon}) => [lat, lon])(lookup.facilities.get('F-009'))")
    card = page.locator("[id='card-F-009>Q1']")
    assert _lines(page)["ring"] is False and _lines(page)["offers"] == []  # nothing until the pointer is on a card
    card.hover()
    page.wait_for_function("focusRing && [...crewMarkers.values()].some(e => e.offer)")
    shown = _lines(page)
    assert shown["offers"] == ["C-01", "C-02"] and shown["routes"] == []  # recommended and alternate, none assigned
    for end in shown["offerEnds"]:
        assert max(abs(end["lat"] - facility[0]), abs(end["lng"] - facility[1])) < 1e-9
    page.mouse.move(5, 5)  # off the card: the map goes quiet again
    page.wait_for_function("!focusRing && ![...crewMarkers.values()].some(e => e.offer)")
    card.click()  # pinning keeps it without the pointer
    page.mouse.move(5, 5)
    page.evaluate("poll()")  # the redraw rebuilds the cards
    page.wait_for_function("focusRing && [...crewMarkers.values()].some(e => e.offer)")
    assert _lines(page)["offers"] == ["C-01", "C-02"]
    assert "pinned" in card.get_attribute("class")
    assert card.locator(".pin-btn").get_attribute("aria-pressed") == "true"
    assert problems == []


def test_an_assigned_crew_keeps_its_route_and_is_not_also_drawn_as_an_offer(open_console):
    working = {"type": "UTILITY", "status": "EN_ROUTE", "lat": 47.2, "lon": -122.4, "assigned_facility_id": "F-009"}
    page, problems = open_console("assigned-route", [_dispatch("F-009", 1), _dispatch("F-009", 2)], [("C-01", working)])
    page.locator("[id='card-F-009>Q1']").hover()
    page.wait_for_function("[...crewMarkers.values()].some(e => e.route)")
    shown = _lines(page)
    assert shown["routes"] == ["C-01"] and shown["offers"] == ["C-02"] and shown["ring"] is True
    assert problems == []


def test_clicking_a_facility_marker_pins_and_scrolls_to_its_card(open_console, drill_dir):
    ids = _facility_ids(drill_dir, 30)
    page, problems = open_console("marker-click", [_dispatch(f, 1) for f in ids])
    target = page.evaluate("[...document.querySelectorAll('#dispatches .card')].at(-1).dataset.facility")
    inside = """c => {
        const a = document.querySelector('aside').getBoundingClientRect(), r = c.getBoundingClientRect();
        return r.top >= a.top && r.bottom <= a.bottom;
    }"""
    card = page.locator(f"#dispatches .card[data-facility='{target}']")
    assert card.evaluate(inside) is False  # the last card of a long list starts off-screen

    def click_marker(facility_id):
        # The marker's own pixel centre: setView's centre is not exactly where the browser lays the marker out.
        x, y = page.evaluate(
            """id => {
                const f = lookup.facilities.get(id);
                map.setView([f.lat, f.lon], 15, { animate: false });
                const at = l => l.getLatLng().lat === f.lat && l.getLatLng().lng === f.lon;
                const mk = layers.facilities.getLayers().find(at);
                const r = mk._path.getBoundingClientRect();
                return [r.x + r.width / 2, r.y + r.height / 2];
            }""",
            facility_id,
        )
        page.mouse.click(x, y)

    click_marker(target)
    page.wait_for_function("t => focus.pinned === t", arg=target)
    assert "pinned" in card.get_attribute("class") and card.evaluate(inside) is True
    page.evaluate("poll()")  # pin state survives the redraw
    page.wait_for_function(
        """t => focus.pinned === t &&
            document.querySelector(`#dispatches .card[data-facility='${t}']`).classList.contains('pinned')""",
        arg=target,
    )
    assert page.locator("#dispatches .card.pinned").count() == 1
    # A facility with no card leaves the pin alone: only its tooltip shows.
    with_card = set(ids)
    bare = next(f for f in _facility_ids(drill_dir, 200) if f not in with_card)
    click_marker(bare)
    assert page.evaluate("focus.pinned") == target
    assert problems == []


def test_pinning_a_card_fits_the_map_to_its_facility_and_crews_once(open_console):
    page, problems = open_console("pin-fit", [_dispatch("F-009", 1), _dispatch("F-009", 2)])
    page.emulate_media(reduced_motion="reduce")  # no flight, so the view is final as soon as the call returns
    page.evaluate("map.setView([47.45, -122.45], 7, { animate: false })")  # region zoom, everything tiny
    before = page.evaluate("map.getZoom()")
    card = page.locator("[id='card-F-009>Q1']")
    card.hover()
    page.wait_for_function("[...crewMarkers.values()].some(e => e.offer)")
    assert page.evaluate("map.getZoom()") == before  # hover never moves the map
    card.click()
    page.wait_for_function("focus.pinned === 'F-009'")
    fitted = page.evaluate(
        """() => {
            const b = map.getBounds(), f = lookup.facilities.get('F-009');
            const at = id => crewMarkers.get(id).marker.getLatLng();
            const pts = [[f.lat, f.lon], at("C-01"), at("C-02")];
            return { zoom: map.getZoom(), all: pts.every(p => b.contains(p)), centre: map.getCenter() };
        }"""
    )
    assert fitted["zoom"] > before and fitted["zoom"] <= 14 and fitted["all"]
    # Panning away and a data refresh must not pull the map back.
    page.evaluate("map.setView([47.9, -121.9], map.getZoom(), { animate: false })")
    page.evaluate("poll()")
    page.wait_for_function("document.querySelector('#status').textContent.startsWith('Served live')")
    assert page.evaluate("[map.getCenter().lat, map.getZoom()]") == [pytest.approx(47.9), fitted["zoom"]]
    # Unpinning leaves the view where it is.
    card.click()
    page.wait_for_function("focus.pinned === null")
    assert page.evaluate("map.getZoom()") == fitted["zoom"]
    assert problems == []


def test_the_pin_button_pins_from_the_keyboard_and_refits_the_map(open_console):
    page, problems = open_console("pin-key", [_dispatch("F-009", 1), _dispatch("F-009", 2)])
    page.emulate_media(reduced_motion="reduce")
    page.evaluate("map.setView([47.45, -122.45], 7, { animate: false })")
    before = page.evaluate("map.getZoom()")
    card = page.locator("[id='card-F-009>Q1']")
    # The card is a plain container: the toggle is a real button inside it, not a nested role=button.
    assert card.get_attribute("role") is None and card.get_attribute("tabindex") is None
    pin = card.locator(".pin-btn")
    name = page.evaluate("lookup.facilities.get('F-009').name")
    assert pin.get_attribute("aria-pressed") == "false" and name in pin.get_attribute("aria-label")
    assert pin.get_attribute("aria-label").startswith("Show on map")  # label contains the visible text
    pin.focus()
    page.keyboard.press("Space")
    page.wait_for_function("focus.pinned === 'F-009'")
    assert pin.get_attribute("aria-pressed") == "true" and page.evaluate("map.getZoom()") > before
    assert card.locator(".pin-cue").is_visible()
    page.evaluate("poll()")  # redraw rebuilds the card: state and focus survive
    page.wait_for_function("document.activeElement.classList.contains('pin-btn')")
    assert page.locator("[id='card-F-009>Q1'] .pin-btn").get_attribute("aria-pressed") == "true"
    # Keys on the decision buttons act on the button, not the pin.
    page.locator("[id='card-F-009>Q1']").get_by_role("button", name="Accept recommended").focus()
    page.keyboard.press("Enter")
    page.wait_for_function("document.querySelector(\"[id='card-F-009>Q1'] .sent\")")
    assert page.evaluate("focus.pinned") == "F-009"
    assert page.evaluate("document.activeElement.classList.contains('pin-btn')")  # focus is not dropped to the page top
    assert page.locator("#announce").inner_text() == "Recorded (DRILL, not sent to crews): accept recommended crew"
    page.keyboard.press("Escape")
    page.wait_for_function("focus.pinned === null")
    assert page.locator("[id='card-F-009>Q1'] .pin-btn").get_attribute("aria-pressed") == "false"
    assert problems == []


def test_tab_reaches_a_pin_button_and_enter_pins_it_and_the_skip_link_lands_on_the_cards(open_console):
    page, problems = open_console("pin-tab", [_dispatch("F-009", 1), _dispatch("F-009", 2)])
    page.emulate_media(reduced_motion="reduce")
    page.evaluate("map.setView([47.45, -122.45], 7, { animate: false })")
    before = page.evaluate("map.getZoom()")
    page.keyboard.press("Tab")
    assert page.evaluate("document.activeElement.className") == "skip"
    page.keyboard.press("Enter")
    assert page.evaluate("location.hash") == "#dispatches"
    seen = []
    for _ in range(60):  # crew markers are not tab stops, so the pin button is only a few presses away
        page.keyboard.press("Tab")
        seen.append(page.evaluate("document.activeElement.tagName + '.' + document.activeElement.className"))
        if "pin-btn" in seen[-1]:
            break
    assert "pin-btn" in seen[-1], seen[-12:]
    page.keyboard.press("Enter")
    page.wait_for_function("focus.pinned === 'F-009'")
    assert page.locator("[id='card-F-009>Q1'] .pin-btn").get_attribute("aria-pressed") == "true"
    assert page.evaluate("map.getZoom()") > before
    assert problems == []


def test_first_load_of_the_replay_fits_the_map_and_shows_the_banner(open_console):
    """A hazard ring plus HIGH facilities is the case that used to throw in fitMap on the first poll.

    The replay also holds real USGS quakes far from the region, which fitMap leaves out, so only the drill rings
    must fit.
    """
    page, problems = open_console("replay", None, base=REPLAY, fake=True)
    statuses = page.evaluate("window.__statuses")
    assert not [t for t in statuses if t.startswith("update failed")], statuses  # the first poll, not the second
    assert statuses[-1].startswith("Offline replay of a recorded drill") and "not live" in statuses[-1]
    assert page.locator("#drill-banner").is_visible()
    fitted = page.evaluate(
        """() => {
            const b = map.getBounds(), c = map.getCenter();
            const high = [...lookup.facilities.values()].filter(f => f.risk === 'HIGH');
            const rings = [...lookup.hazards.values()].filter(h => h.lat != null && h.is_drill).map(h => {
                const dLat = ringKm(h) / 111.32, dLon = dLat / Math.cos(h.lat * Math.PI / 180);
                return [[h.lat - dLat, h.lon - dLon], [h.lat + dLat, h.lon + dLon]];
            });
            const stops = document.querySelectorAll('#map path[tabindex]:not([tabindex="-1"])').length;
            return { n: high.length, rings: rings.length, zoom: map.getZoom(), tabStops: stops,
                     moved: c.lat !== 47.45 || c.lng !== -122.45, span: b.getEast() - b.getWest(),
                     all: high.every(f => b.contains([f.lat, f.lon])),
                     boxes: rings.every(r => b.contains(L.latLngBounds(r))) };
        }"""
    )
    assert fitted["n"] > 0 and fitted["rings"] == 2 and fitted["all"]
    assert fitted["moved"] and fitted["zoom"] != 9 and fitted["boxes"]  # fitted by the first poll, not the default view
    assert fitted["span"] < 10  # far-away USGS quakes in the replay do not widen the fit to the Pacific
    assert fitted["tabStops"] == 0  # 120+ unnamed facility paths are not Tab stops
    page.evaluate("poll()")  # a later poll keeps the fit and the status
    assert "update failed" not in page.locator("#status").inner_text()
    text = page.locator("#dispatches").inner_text()
    assert "Re-planned" in text and "criticality-" not in text
    # The replay's re-planned cards all have a crew working, so they are collapsed: their history is in the DOM only.
    assert "earlier option" in page.locator("#dispatches details.history > summary").first.text_content()
    assert page.locator("#dispatches .option.superseded .opt-label").first.text_content() == "Withdrawn"
    assert page.locator("#dispatches a.replaced-by").first.text_content().startswith("Replaced by crew C-")
    assert "Awaiting decision" in page.locator("#headline .kpi.todo").inner_text()
    assert problems == []


def _shelter(name):
    return {
        "name": name,
        "lat": 47.5,
        "lon": -122.3,
        "capacity": 50,
        "available_spaces": 40,
        "as_of": "2030-01-01 00:00:00.000000",
    }


def test_reason_text_names_shelters_without_touching_the_stored_reason(open_console):
    reasons = {
        "F-009": "S-1 and S-10 are open; S-99 is not known; X-S-1 stays",
        "F-010": "Cedar Shelter One (S-1) is the nearest",
    }
    feed = []
    for fid, reason in reasons.items():
        key, row = _dispatch(fid, 1)
        feed.append((key, {**row, "reason": reason}))
    shelters = {
        "shelter_inventory.jsonl": [("S-1", _shelter("Cedar Shelter One")), ("S-10", _shelter("Cedar Shelter Ten"))]
    }
    page, problems = open_console("reason", feed, append=shelters)
    first = page.locator("[id='card-F-009>Q1'] .why").inner_text()
    assert "Cedar Shelter One (S-1) and Cedar Shelter Ten (S-10) are open" in first
    assert (
        "(S-1)0" not in first and "S-99 is not known" in first and "X-S-1 stays" in first
    )  # unknown and embedded stay raw
    second = page.locator("[id='card-F-010>Q1'] .why").inner_text()
    assert "Cedar Shelter One (S-1) is the nearest" in second and "(Cedar" not in second  # no double wrap
    stored = page.evaluate("fetch('/api/dispatches').then(r => r.json())")
    assert {r["facility_id"]: r["reason"] for r in stored} == reasons  # display only: the API is untouched
    assert problems == []


def _expire(base):
    """Newer EXPIRED rows for both drill events, as the live feed writes when a drill ends."""
    rows = [json.loads(line) for line in (base / "hazard_events.jsonl").read_text(encoding="utf-8").splitlines()]
    return [
        (r["key"], {**r["value"], "occurred_at": "2030-01-01 00:00:00.000000", "severity": "EXPIRED"}) for r in rows
    ]


def test_after_the_drill_hazards_expire_the_cards_keep_the_banner_count_and_event_names(open_console):
    page, problems = open_console(
        "expired", None, base=REPLAY, fake=True, append={"hazard_events.jsonl": _expire(REPLAY)}
    )
    assert page.evaluate("fetch('/api/hazards').then(r => r.json())") == []  # nothing active any more
    assert page.locator("#drill-banner").is_visible()  # the cards still offer DRILL decisions
    tile = page.locator("#headline .kpi.todo").inner_text()
    assert "Awaiting decision" in tile and not tile.startswith("0\n")
    assert page.locator("#dispatches .decide").count() > 0
    chips = page.locator("#dispatches .chip.event").all_inner_texts()
    assert chips and all(t.startswith("Quake ") for t in chips) and not any("DRILL-" in t for t in chips)
    assert not [t for t in page.evaluate("window.__statuses") if t.startswith("update failed")]
    assert problems == []


def test_withdrawn_history_opens_on_pin_and_keeps_its_state_and_focus_across_the_redraw(open_console):
    page, problems = open_console("history", FEED)
    card = page.locator("[id='card-F-1>Q1']")
    history = card.locator("details.history")
    assert history.locator("summary").inner_text() == "Re-planned: 2 earlier options withdrawn"
    assert history.evaluate("d => d.open") is False  # closed until the card is pinned
    card.locator(".pin-btn").click()
    assert history.evaluate("d => d.open") is True
    history.locator("summary").focus()
    page.keyboard.press("Enter")  # the operator closes it while pinned
    page.evaluate("poll()")  # the redraw rebuilds every card
    history = page.locator("[id='card-F-1>Q1'] details.history")
    assert history.evaluate("d => d.open") is False
    assert page.evaluate("document.activeElement.matches('details.history > summary')")
    assert page.evaluate("focus.pinned") == "F-1"  # the summary click is not a card click
    assert problems == []


def test_a_card_with_a_crew_already_working_collapses_to_one_status_line_and_expands_when_pinned(open_console):
    page, problems = open_console(
        "settled",
        [_dispatch("F-009", 1)],
        crews=[
            (
                "C-01",
                {"type": "MEDICAL", "status": "EN_ROUTE", "lat": 47.3, "lon": -122.4, "assigned_facility_id": "F-009"},
            )
        ],
    )
    card = page.locator("[id='card-F-009>Q1']")
    assert card.locator(".status-line").inner_text() == "Crew en route: Medical crew C-01"
    assert card.locator(".drill-tag").is_visible() and card.locator(".chip.crit").is_visible()
    assert not card.locator(".options").is_visible() and not card.locator(".why").is_visible()
    card.locator(".pin-btn").click()
    assert card.locator(".options").is_visible() and card.locator(".why").is_visible()
    assert problems == []


SITREP_FIXTURE = Path(__file__).resolve().parent / "fixtures" / "sitreps"


def test_zone_briefings_pair_the_newest_report_with_the_zone_facts(open_console):
    page, problems = open_console("sitreps", None, base=SITREP_FIXTURE)
    page.wait_for_selector("#zones .briefing .report:not(.pending)")
    section = page.locator("#briefings")
    assert section.locator("h2").text_content() == "Zone briefings"
    assert "Situation-report agent (Claude)" in section.locator("p.by").first.inner_text()
    cards = section.locator(".briefing")
    assert cards.first.locator("h3").count() == 1
    # Sorted by High count: WAZ316 (18) before WAZ317 (5), then WAZ309 (4).
    tacoma = cards.nth(0).inner_text()
    assert "Tacoma area (WAZ316)" in tacoma and "DRILL" in tacoma and "report as of 05:43 UTC" in tacoma
    assert "Now: 18 High 21 Elevated 4,574 occupants" in " ".join(tacoma.split())
    assert "no shelter in zone" not in tacoma and "open shelter spaces" in tacoma  # the zone has a shelter facility
    assert "crews available" not in tacoma
    assert "DRILL: 18 facilities at High risk" in tacoma and "Zone WAZ316:" not in tacoma  # prefix stripped
    assert "Report written at" not in tacoma  # report and live count agree
    assert "Olympia area (WAZ317)" in cards.nth(1).inner_text()
    assert page.evaluate("lastSitrepCount") == 2  # the count the announcement is keyed on
    assert problems == []


def test_a_report_older_than_the_live_count_says_so_and_a_zone_without_shelters_says_that(open_console):
    page, problems = open_console("stale", None, base=SITREP_FIXTURE)
    page.wait_for_selector("#zones .briefing .report:not(.pending)")
    olympia = page.locator("#briefings .briefing").nth(1)
    assert "Report written at 3 High; now 5 High" in olympia.inner_text()
    assert "no shelter in zone" in olympia.inner_text()
    assert page.locator("#briefings .briefing").nth(0).evaluate("e => e.classList.contains('hi')")
    assert problems == []


def test_the_drill_tag_follows_the_live_zone_not_the_report(open_console):
    mixed = (
        "WAZ316",
        {
            "facilities_high": 18,
            "facilities_watch": 21,
            "people_exposed": 4574,
            "crews_available": 2,
            "shelter_spaces": 0,
            "source": "MIXED",
            "is_drill": False,
            "updated_at": "2030-01-01 00:00:00.000000",
        },
    )
    page, problems = open_console("mixed", None, base=SITREP_FIXTURE, append={"zone_impact.jsonl": [mixed]})
    page.wait_for_selector("#zones .briefing .report:not(.pending)")
    assert "REAL + DRILL" in page.locator("#briefings .briefing").nth(0).locator("h3").inner_text()
    assert problems == []


def test_zones_without_a_report_say_why_and_only_the_top_three_show_the_rest_fold(open_console):
    extra = [
        (
            f"WAZ4{n}",
            {
                "facilities_high": h,
                "facilities_watch": w,
                "people_exposed": 10,
                "crews_available": 0,
                "shelter_spaces": 0,
                "source": "SIMULATED",
                "is_drill": True,
                "updated_at": "2030-01-01 00:00:00.000000",
            },
        )
        for n, h, w in ((1, 0, 3), (2, 2, 0))
    ]
    page, problems = open_console("many", None, base=REPLAY, fake=True, append={"zone_impact.jsonl": extra})
    page.wait_for_selector("#zones .briefing")
    top = page.locator("#zones > .briefing")
    assert top.count() == 3
    page.locator("#zones details.more-zones").wait_for()
    assert page.locator("#zones details.more-zones > summary").inner_text() == "2 more zones"
    texts = page.locator("#zones .briefing").evaluate_all("els => els.map(e => e.textContent)")
    assert any("Report pending: written when the zone's High count first reaches 1, 2, 4, 8 or 16" in t for t in texts)
    assert any("No High facilities: no report" in t for t in texts)  # the Elevated-only zone is in the fold
    assert not page.locator("#zones details.more-zones .briefing").first.is_visible()
    assert problems == []


def test_the_fold_is_remembered_across_a_reload_and_a_narrow_window_starts_closed(open_console):
    page, problems = open_console("fold", None, base=SITREP_FIXTURE)
    section = page.locator("#briefings")
    assert section.locator("details").first.evaluate("d => d.open")  # 1400 px wide: open
    section.locator("summary").first.click()
    page.wait_for_timeout(200)
    page.reload()
    page.wait_for_selector("#zones .briefing", state="attached")
    assert not section.locator("details").first.evaluate("d => d.open")
    page.set_viewport_size({"width": 700, "height": 900})
    page.evaluate("localStorage.clear()")
    page.reload()
    page.wait_for_selector("#zones .briefing", state="attached")
    assert not section.locator("details").first.evaluate("d => d.open")
    assert problems == []


def test_the_replay_shows_report_pending_briefings_with_the_zone_facts(open_console):
    page, problems = open_console("no-sitreps", None, base=REPLAY, fake=True, without=("sitreps.jsonl",))
    cards = page.locator("#briefings .briefing")
    assert cards.count() >= 2
    assert all("Report pending" in t and "High" in t for t in cards.all_inner_texts())
    assert "Zone impact" not in page.locator("aside").inner_text()
    assert problems == []


def test_the_replay_shows_the_recorded_zone_reports(open_console):
    page, problems = open_console("replay-sitreps", None, base=REPLAY, fake=True)
    texts = page.locator("#briefings .briefing").all_inner_texts()
    assert sum("DRILL:" in t for t in texts) >= 2  # the replay carries the agent's reports for the hit zones
    assert problems == []


def test_zone_facts_render_when_sitreps_fail_and_the_rest_of_the_page_is_unaffected(browser, tmp_path):
    d = tmp_path / "sitreps-500"
    d.mkdir()
    for f in SITREP_FIXTURE.glob("*.jsonl"):
        (d / f.name).write_bytes(f.read_bytes())
    server, thread, url = _serve(d)
    page = browser.new_page(viewport={"width": 1400, "height": 900})
    try:
        page.add_init_script(STATUS_LOG)
        page.route("**/api/sitreps", lambda route: route.fulfill(status=500, body="boom"))
        page.goto(url)
        page.wait_for_function("/^Served live/.test(document.querySelector('#status').textContent)", timeout=20000)
        page.wait_for_timeout(1000)
        cards = page.locator("#briefings .briefing")
        assert cards.count() >= 2 and "18 High" in " ".join(cards.first.inner_text().split())
        assert all("Report pending" in t for t in cards.all_inner_texts())
        assert not any("update failed" in s for s in page.evaluate("window.__statuses"))
        assert page.locator("#dispatches .card, #dispatches .empty").count() > 0
        assert page.locator("#headline .kpi").count() > 0
    finally:
        page.close()
        server.should_exit = True
        thread.join(timeout=5)


def _fixture_table(name):
    rows = {}
    for line in (SITREP_FIXTURE / f"{name}.jsonl").read_text(encoding="utf-8").splitlines():
        rec = json.loads(line)
        old = rows.get(rec["key"])
        stamp = rec["value"].get("updated_at") or rec["value"].get("as_of") or rec["value"].get("recommended_at") or ""
        if old is None or stamp >= old[0]:
            rows[rec["key"]] = (stamp, rec["value"])
    return {k: v for k, (_, v) in rows.items()}


def _fixture_zone_facts():
    """What the console should derive from the sitreps fixture, computed here from the raw rows."""
    facilities = _fixture_table("facility_state")
    dispatches = _fixture_table("dispatches")
    crews = _fixture_table("crews")
    groups = {}
    for key, d in dispatches.items():
        groups.setdefault((d["facility_id"], d["event_id"]), {})[key] = d
    awaiting = []  # (facility, event, offered dispatch ids): open and no crew already working the facility
    for (fid, eid), rows in groups.items():
        live = [d for d in rows.values() if d["status"] != "SUPERSEDED"]
        if not any(d["status"] in ("OFFERED", "ACCEPTED") for d in rows.values()):
            continue
        working = any(
            crews.get(d["crew_id"], {}).get("status") not in (None, "AVAILABLE")
            and crews[d["crew_id"]].get("assigned_facility_id") == fid
            for d in live
        )
        if not working:
            awaiting.append((fid, eid, [k for k, d in rows.items() if d["status"] == "OFFERED"]))
    return facilities, dispatches, awaiting


def _zone_cards(zone):
    facilities, dispatches, _ = _fixture_zone_facts()
    return {
        (d["facility_id"], d["event_id"])
        for d in dispatches.values()
        if facilities[d["facility_id"]]["nws_zone"] == zone
    }


def _lit(page):
    return page.locator("#dispatches .card.zone-lit").count()


def test_a_zone_button_fits_the_map_to_its_high_facilities_lights_its_cards_and_esc_clears_it(open_console):
    page, problems = open_console("zone-focus", None, base=SITREP_FIXTURE)
    page.wait_for_selector("#zones .zone-btn")
    page.emulate_media(reduced_motion="reduce")
    page.evaluate("map.setView([47.45, -122.45], 7, { animate: false })")
    before = page.evaluate("map.getZoom()")
    facilities, _, _ = _fixture_zone_facts()
    high = [f for f in facilities.values() if f["nws_zone"] == "WAZ316" and f["risk"] == "HIGH"]
    button = page.locator("#zones .zone-btn", has_text="WAZ316")
    assert button.evaluate("b => b.tagName") == "BUTTON" and button.get_attribute("aria-pressed") == "false"
    assert _lit(page) == 0
    button.click()
    assert button.get_attribute("aria-pressed") == "true"
    fitted = page.evaluate(
        """pts => { const b = map.getBounds(); return { zoom: map.getZoom(), all: pts.every(p => b.contains(p)) }; }""",
        [[f["lat"], f["lon"]] for f in high],
    )
    assert fitted["all"] and before < fitted["zoom"] <= 14
    assert page.locator("#announce").inner_text() == f"Zone WAZ316 focused: {len(high)} High facilities"
    # The cards of exactly this zone are lit; the others keep their normal look (nothing is dimmed).
    assert _lit(page) == len(_zone_cards("WAZ316")) > 0
    assert page.locator("#dispatches .card:not(.zone-lit)").evaluate_all(
        "c => c.every(x => getComputedStyle(x).opacity === '1')"
    )
    # A poll neither refits nor drops the focus.
    page.evaluate("map.setView([47.9, -121.9], map.getZoom(), { animate: false })")
    page.evaluate("poll()")
    page.wait_for_function("document.querySelector('#status').textContent.startsWith('Served live')")
    assert page.evaluate("map.getCenter().lat") == pytest.approx(47.9)
    assert page.locator("#zones .zone-btn", has_text="WAZ316").get_attribute("aria-pressed") == "true"
    assert _lit(page) == len(_zone_cards("WAZ316"))
    page.keyboard.press("Escape")
    assert button.get_attribute("aria-pressed") == "false" and _lit(page) == 0
    # Pressing the same button again also clears it.
    button.click()
    button.click()
    assert button.get_attribute("aria-pressed") == "false" and _lit(page) == 0
    assert problems == []


def test_zone_focus_and_a_card_pin_clear_each_other(open_console):
    page, problems = open_console("zone-vs-pin", None, base=SITREP_FIXTURE)
    page.wait_for_selector("#zones .zone-btn")
    zone = page.locator("#zones .zone-btn", has_text="WAZ316")
    zone.click()
    assert _lit(page) > 0
    page.locator("#dispatches .card .pin-btn").first.click()
    assert page.evaluate("zoneFocus") is None and _lit(page) == 0
    assert zone.get_attribute("aria-pressed") == "false"
    assert page.evaluate("focus.pinned") is not None
    zone.click()
    assert page.evaluate("focus.pinned") is None and page.locator("#dispatches .card.pinned").count() == 0
    assert page.locator("#dispatches .pin-btn[aria-pressed=true]").count() == 0
    assert zone.get_attribute("aria-pressed") == "true"
    assert problems == []


def test_the_zone_button_works_from_the_keyboard_and_keeps_focus_across_a_redraw(open_console):
    page, problems = open_console("zone-keys", None, base=SITREP_FIXTURE)
    page.wait_for_selector("#zones .zone-btn")
    zone = page.locator("#zones .zone-btn", has_text="WAZ316")
    zone.focus()
    page.keyboard.press("Enter")
    assert zone.get_attribute("aria-pressed") == "true"
    page.evaluate("poll()")
    page.wait_for_function("document.querySelector('#status').textContent.startsWith('Served live')")
    assert page.evaluate("document.activeElement.dataset.zone") == "WAZ316"
    page.keyboard.press("Space")
    assert zone.get_attribute("aria-pressed") == "false" and _lit(page) == 0
    assert problems == []


def test_needs_attention_lines_show_only_non_zero_items_in_order(open_console):
    facilities, dispatches, awaiting = _fixture_zone_facts()
    zones = _fixture_table("zone_impact")
    # Drop every card of two WAZ316 High facilities so the zone has High facilities without a recommendation.
    bare = [k for k, f in facilities.items() if f["nws_zone"] == "WAZ316" and f["risk"] == "HIGH"][:2]
    kept = [(k, d) for k, d in dispatches.items() if d["facility_id"] not in bare]
    page, problems = open_console("attention", kept, base=SITREP_FIXTURE)
    page.wait_for_selector("#zones .briefing .attention")
    awaiting = [a for a in _fixture_zone_facts()[2] if a[0] not in bare]  # same rule, minus the dropped cards
    shelter_zones = {f["nws_zone"] for f in facilities.values() if f["type"] == "SHELTER"}

    def expected(zone):
        high = [k for k, f in facilities.items() if f["nws_zone"] == zone and f["risk"] == "HIGH"]
        have = {(d["facility_id"], d["event_id"]) for d in kept_rows.values()}
        n_bare = sum((k, facilities[k]["top_event_id"]) not in have for k in high)
        n_cards = sum(facilities[a[0]]["nws_zone"] == zone for a in awaiting)
        over = zones[zone]["people_exposed"] - zones[zone]["shelter_spaces"] if zone in shelter_zones else 0
        out = []
        if n_bare:
            out.append(f"{n_bare:,} High without a recommendation")
        if n_cards:
            out.append(f"{n_cards:,} {'card' if n_cards == 1 else 'cards'} awaiting a decision")
        if over > 0:
            out.append(f"{over:,} more occupants than open shelter spaces")
        return "Needs attention: " + " · ".join(out) if out else None

    kept_rows = dict(kept)
    texts = page.locator("#zones .briefing").evaluate_all(
        """els => els.map(e => [e.querySelector('.zone-btn').dataset.zone,
                                e.querySelector('.attention')?.textContent ?? null])"""
    )
    assert texts
    for zone, text in texts:
        assert text == expected(zone), zone
    got = dict(texts)
    assert got["WAZ316"].startswith("Needs attention: 2 High without a recommendation")
    assert "no shelter" not in (got["WAZ317"] or "") and "occupants than" not in (got["WAZ317"] or "")  # zone has none
    assert problems == []


def test_a_recorded_decision_leaves_the_awaiting_count_and_shows_accepted_after_a_reload(open_console):
    page, problems = open_console("undecided", None, base=SITREP_FIXTURE)
    page.wait_for_selector("#zones .zone-btn")
    start = page.evaluate("awaitingCards")
    _, _, awaiting = _fixture_zone_facts()
    assert start == len(awaiting)
    fid, _, offered = awaiting[0]
    decision = {
        "decided_at": "2026-12-12T06:10:00+00:00",
        "action": "ACCEPT",
        "crew_id": "C-01",
        "facility_id": fid,
        "is_drill": True,
    }
    page, problems = open_console(
        "decided", None, base=SITREP_FIXTURE, append={"decisions.jsonl": [(offered[0], decision)]}
    )
    page.wait_for_function("recorded.size === 1")
    assert page.evaluate("awaitingCards") == start - 1
    assert page.locator("#headline .kpi.todo b").inner_text() == str(start - 1)
    card = page.locator(f"#dispatches .card[data-facility='{fid}']").first
    assert "Accepted (DRILL)" in card.inner_text() and card.locator(".decide button").count() == 0
    page.reload()
    page.wait_for_function("recorded.size === 1 && document.querySelector('#dispatches .card')")
    assert (
        page.locator(f"#dispatches .card[data-facility='{fid}']").first.locator(".decided").inner_text()
        == "Accepted (DRILL)"
    )
    assert page.evaluate("awaitingCards") == start - 1
    assert problems == []


def test_the_timeline_replay_grows_the_cards_as_its_clock_advances_and_names_the_drill_minute(browser, tmp_path):
    now = [0.0]
    backend = TimelineLightning(TIMELINE, speed=10, clock=lambda: now[0])
    server, thread, url = _serve(tmp_path, fake=True, backend=backend)
    page = browser.new_page(viewport={"width": 1400, "height": 900})
    problems = []
    page.on("pageerror", lambda e: problems.append(f"script error: {e}"))
    page.on("response", lambda r: r.status < 400 or TILE_HOST in r.url or problems.append(f"{r.status}: {r.url}"))
    try:
        page.goto(url)
        page.wait_for_function("/^Offline replay/.test(document.querySelector('#status').textContent)", timeout=20000)

        def advance(drill_seconds):
            now[0] += drill_seconds / backend.speed
            # All three timers' work, as the page would do within 5 s: reports and decisions have their own polls.
            page.evaluate("Promise.all([poll(), pollSitreps(), pollDecisions()])")
            return page.locator("#dispatches .card").count(), page.locator("#status").inner_text()

        cards, status = page.locator("#dispatches .card").count(), page.locator("#status").inner_text()
        assert cards == 0 and "T-0:10 of 35:51, 10x" in status and "not live" in status
        counts = [cards]
        for step in (300, 300, 600, 1500):  # to T+4:50, T+9:50, T+19:50 and past the end
            cards, status = advance(step)
            counts.append(cards)
        assert counts == sorted(counts) and counts[1] > 0 and counts[-1] > counts[1], counts
        assert "T+35:51 of 35:51" in status and "end of recording" in status
        assert sum("DRILL:" in t for t in page.locator("#briefings .briefing").all_inner_texts()) >= 2
        SCREENSHOTS.mkdir(parents=True, exist_ok=True)
        page.screenshot(path=str(SCREENSHOTS / "timeline-end.png"))
    finally:
        page.close()
        server.should_exit = True
        thread.join(timeout=5)
    assert problems == []


def _click_marker(page, facility_id):
    """A real mouse click at the marker's own pixel centre, as test_clicking_a_facility_marker does."""
    x, y = page.evaluate(
        """id => {
            const f = lookup.facilities.get(id);
            map.setView([f.lat, f.lon], 15, { animate: false });
            const at = l => l.getLatLng().lat === f.lat && l.getLatLng().lng === f.lon;
            const r = layers.facilities.getLayers().find(at)._path.getBoundingClientRect();
            return [r.x + r.width / 2, r.y + r.height / 2];
        }""",
        facility_id,
    )
    page.mouse.click(x, y)


def _sensor_console(open_console):
    fixture = Path(__file__).resolve().parent / "fixtures" / "sensor-anomaly"
    append = {
        f.name: [(r["key"], r["value"]) for r in map(json.loads, f.read_text(encoding="utf-8").splitlines())]
        for f in fixture.glob("*.jsonl")
    }
    return open_console("sensor-anomaly", None, append=append)


def test_clicking_an_elevated_bridge_shows_the_sensor_reason_and_the_band_chart(open_console):
    page, problems = _sensor_console(open_console)
    box = page.locator("#facility-detail")
    assert box.is_hidden()
    _click_marker(page, "F-097")
    page.wait_for_selector("#facility-detail svg.sensor-chart")
    text = box.inner_text()
    assert "cedar narrows bridge" in text.lower() and "DRILL" in text
    assert "Elevated - bridge sensor anomaly (DRILL), 0.48 g, above the 0.20 g alarm level" in text
    assert "Flagged by the fixed alarm level" in text
    assert "The fixed alarm level (0.20 g) is not drawn." in text and "adapts as the model learns" in text
    assert "g is acceleration as a fraction of gravity" in text and "SIMULATED" in text
    assert [t.strip() for t in page.locator("#facility-detail .sensor-key span").all_inner_texts()] == [
        "Reading",
        "Normal band",
        "Flagged reading",
    ]
    assert (
        page.locator("#facility-detail svg .bound").count() == 1
        and page.locator("#facility-detail svg .band").count() == 1
    )
    assert page.locator("#facility-detail svg .flag").count() >= 1
    # The pointer is still over the marker, so its tooltip is showing.
    tip = page.locator(".leaflet-tooltip").inner_text()
    assert (
        "Cedar Narrows Bridge" in tip and "bridge sensor anomaly (DRILL)" in tip and tip.count("\n") == 1
    )  # two lines
    assert page.evaluate("document.activeElement.id") == "facility-detail"
    SCREENSHOTS.mkdir(parents=True, exist_ok=True)
    page.screenshot(path=str(SCREENSHOTS / "sensor-panel.png"))
    for scheme in ("light", "dark"):
        page.emulate_media(color_scheme=scheme)
        page.screenshot(path=str(SCREENSHOTS / f"sensor-panel-{scheme}.png"))
    assert problems == []


def test_the_sensor_label_reads_in_the_panel_the_event_name_and_the_kind_word(open_console):
    page, problems = _sensor_console(open_console)
    assert (
        page.evaluate("kindLabel('SENSOR')") == "bridge sensor anomaly"
        and page.evaluate("kindLabel('QUAKE')") == "quake"
    )
    assert (
        page.evaluate("eventLabel('DRILL-SENSOR-20261213T204204-F-097')")
        == "Bridge sensor anomaly at Cedar Narrows Bridge"
    )
    _click_marker(page, "F-098")  # the model-only anomaly, with the pre-seconds run id and a single reading
    page.wait_for_selector("#facility-detail .reading-dot")
    text = page.locator("#facility-detail").inner_text()
    assert "bridge sensor anomaly (DRILL), 0.12 g, above its normal band of under 0.04 g (model)" in text
    assert "Flagged by the model\u2019s normal band" in text
    assert problems == []


def test_the_panel_opens_only_for_a_sensor_anomaly_and_escape_closes_it_and_returns_focus(open_console):
    page, problems = _sensor_console(open_console)
    _click_marker(page, "F-097")
    page.wait_for_selector("#facility-detail svg.sensor-chart")
    # A poll with unchanged data must not rebuild the panel (focus on its Close button would be lost).
    page.locator("#facility-detail button").focus()
    page.evaluate("poll()")
    page.wait_for_timeout(500)
    assert page.evaluate("document.activeElement.textContent") == "Close"
    page.keyboard.press("Escape")
    assert page.locator("#facility-detail").is_hidden()
    assert page.evaluate("document.activeElement === map.getContainer() || document.activeElement === document.body")
    # A facility with no sensor anomaly keeps its tooltip only.
    _click_marker(page, "F-099")
    assert page.locator("#facility-detail").is_hidden()
    assert problems == []


def _high_bridge_console(open_console, *, expire_sensor=False):
    """F-097 as the exposure rule leaves it: the quake is the top event at High with a card, while the bridge's own
    SENSOR hazard row is still live (or, with expire_sensor, ended by a newer EXPIRED row)."""
    fixture = Path(__file__).resolve().parent / "fixtures" / "sensor-anomaly"
    append = {
        f.name: [(r["key"], r["value"]) for r in map(json.loads, f.read_text(encoding="utf-8").splitlines())]
        for f in fixture.glob("*.jsonl")
    }
    base = dict(append["facility_state.jsonl"])["F-097"]
    append["facility_state.jsonl"].append(
        (
            "F-097",
            {
                **base,
                "risk": "HIGH",
                "top_kind": "QUAKE",
                "top_event_id": "DRILL-QUAKE-1",
                "updated_at": "2030-01-02 00:00:00.000000",
            },
        )
    )
    append["dispatches.jsonl"] = [_dispatch("F-097", 1)]
    if expire_sensor:
        sensor = dict(append["hazard_events.jsonl"])["DRILL-SENSOR-20261213T204204-F-097"]
        append["hazard_events.jsonl"].append(
            (
                "DRILL-SENSOR-20261213T204204-F-097",
                {**sensor, "severity": "EXPIRED", "occurred_at": "2030-01-02 00:00:00.000000"},
            )
        )
    return open_console("high-bridge-sensor", None, append=append)


def test_a_high_bridge_keeps_its_pinned_card_and_shows_the_sensor_panel_beside_it(open_console):
    page, problems = _high_bridge_console(open_console)
    page.wait_for_selector("#dispatches .card[data-facility='F-097']")
    _click_marker(page, "F-097")
    page.wait_for_selector("#facility-detail svg.sensor-chart")
    card = page.locator("#dispatches .card[data-facility='F-097']")
    assert "pinned" in card.get_attribute("class")  # the card still pins, as for any marker with a card
    text = page.locator("#facility-detail").inner_text()
    assert "DRILL" in text and "High - bridge sensor anomaly (DRILL), 0.48 g, above the 0.20 g alarm level" in text
    assert page.locator("#facility-detail svg .band").count() == 1
    tip = page.locator(".leaflet-tooltip").inner_text()
    assert "risk: High" in tip and "bridge sensor anomaly (DRILL)" in tip
    # Esc closes the panel first and leaves the pin; a second Esc unpins.
    page.keyboard.press("Escape")
    assert page.locator("#facility-detail").is_hidden() and "pinned" in card.get_attribute("class")
    page.keyboard.press("Escape")
    assert "pinned" not in card.get_attribute("class")
    assert problems == []


def test_the_card_of_a_high_bridge_has_a_sensor_reading_button_for_the_keyboard(open_console):
    page, problems = _high_bridge_console(open_console)
    page.wait_for_selector("#dispatches .card[data-facility='F-097']")
    button = page.locator("#dispatches .card[data-facility='F-097'] .sensor-btn")
    assert button.inner_text() == "Sensor reading"
    assert button.get_attribute("aria-label") == "Sensor reading: Cedar Narrows Bridge"
    assert page.locator("#facility-detail").is_hidden()
    button.focus()
    page.keyboard.press("Enter")
    page.wait_for_selector("#facility-detail svg.sensor-chart")
    assert page.evaluate("document.activeElement.id") == "facility-detail"
    page.keyboard.press("Escape")
    assert page.locator("#facility-detail").is_hidden()
    # Focus returns to the button that opened the panel; the map only if a poll redraw replaced the card meanwhile.
    assert page.evaluate(
        "document.activeElement.classList.contains('sensor-btn') || document.activeElement === map.getContainer()"
    )
    SCREENSHOTS.mkdir(parents=True, exist_ok=True)
    page.screenshot(path=str(SCREENSHOTS / "sensor-panel-high-bridge.png"))
    assert problems == []


def test_an_expired_sensor_hazard_offers_no_panel_on_a_high_bridge(open_console):
    page, problems = _high_bridge_console(open_console, expire_sensor=True)
    page.wait_for_selector("#dispatches .card[data-facility='F-097']")
    assert page.locator("#dispatches .card[data-facility='F-097'] .sensor-btn").count() == 0
    _click_marker(page, "F-097")
    assert page.locator("#facility-detail").is_hidden()
    assert "pinned" in page.locator("#dispatches .card[data-facility='F-097']").get_attribute("class")
    assert "sensor" not in page.locator(".leaflet-tooltip").inner_text().lower()
    assert problems == []


def test_the_headline_tile_counts_flagged_bridge_sensors_and_opens_each_in_turn_by_keyboard(open_console):
    page, problems = _sensor_console(open_console)
    tile = page.locator("#headline button.sensor-tile")
    tile.wait_for()
    assert tile.inner_text().replace("\n", " ") == "2 bridge sensors flagged (SIMULATED)"
    assert page.locator("#facility-detail").is_hidden()  # reachable before any card exists
    tile.focus()
    page.keyboard.press("Enter")
    page.wait_for_selector("#facility-detail svg.sensor-chart")
    first = page.locator("#facility-detail h2").text_content()
    assert "Heron Slough Bridge" in first  # the model-only bridge leads; the next press shows Cedar Narrows
    page.evaluate("poll()")  # a poll rebuilds the tiles; the keyboard user's place must survive
    page.wait_for_timeout(500)
    page.locator("#headline button.sensor-tile").click()
    page.wait_for_function("(prev) => document.querySelector('#facility-detail h2').textContent !== prev", arg=first)
    assert problems == []


def test_a_flagged_bridge_is_a_focusable_square_marker_and_the_legend_says_so(open_console):
    page, problems = _sensor_console(open_console)
    squares = page.locator(".sensor-flag-icon")
    squares.first.wait_for()
    assert squares.count() == 2
    assert squares.first.get_attribute("tabindex") == "0" and squares.first.get_attribute("role") == "button"
    assert "SIMULATED" in squares.first.get_attribute("aria-label")
    squares.first.focus()
    page.keyboard.press("Enter")
    page.wait_for_selector("#facility-detail svg.sensor-chart")
    page.evaluate("document.querySelector('.legend').open = true")
    legend = page.locator(".legend").inner_text()
    assert "Bridge with a flagged sensor reading (SIMULATED" in legend and "teal ring" in legend
    assert problems == []


def test_the_chart_has_a_utc_time_axis_and_labels_the_flagged_reading_with_its_time(open_console):
    page, problems = _sensor_console(open_console)
    _click_marker(page, "F-097")
    page.wait_for_selector("#facility-detail svg.sensor-chart")
    assert page.locator("#facility-detail svg .flag-label").text_content() == "flagged 20:47:10 UTC"
    ticks = [t.text_content() for t in page.locator("#facility-detail svg .tick").all()]
    assert ticks[-1].endswith(" UTC") and "20:45:10" in ticks[2]  # window starts 24 readings before the flag
    label = page.locator("#facility-detail svg.sensor-chart").get_attribute("aria-label")
    assert "2 flagged" in label or "flagged, the first 0.48 g at 20:47:10 UTC" in label
    assert problems == []


@pytest.mark.parametrize("size", [{"width": 1440, "height": 900}, {"width": 390, "height": 800}])
def test_opening_the_panel_from_a_card_brings_it_into_view_even_when_the_side_panel_is_scrolled(open_console, size):
    page, problems = _high_bridge_console(open_console)
    page.set_viewport_size(size)
    button = page.locator("#dispatches .card[data-facility='F-097'] .sensor-btn")
    button.wait_for()
    page.evaluate("document.querySelector('aside').scrollTo(0, 99999); window.scrollTo(0, 99999)")
    page.evaluate("matchMedia('(prefers-reduced-motion: reduce)')")  # smooth scrolling is on; wait it out below
    button.click()
    page.wait_for_selector("#facility-detail svg.sensor-chart")
    page.wait_for_function(
        "(() => { const r = document.getElementById('facility-detail').getBoundingClientRect();"
        " return r.top >= 0 && r.top < innerHeight && r.bottom > 0; })()",
        timeout=5000,
    )
    assert problems == []


def test_the_tile_opens_the_model_only_bridge_first(open_console):
    page, problems = _sensor_console(open_console)
    # F-097 (rule and model) is the earlier hazard, F-098 is model-only: the model-only bridge leads.
    page.locator("#headline button.sensor-tile").click()
    page.wait_for_selector("#facility-detail svg.sensor-chart, #facility-detail .by")
    assert "model" in page.locator("#facility-detail .sensor-reason").inner_text()
    assert problems == []


def test_the_panel_title_reads_both_the_old_and_the_new_headline_wording(open_console):
    page, problems = _sensor_console(open_console)
    got = page.evaluate(
        """() => {
          const f = { facility_id: "X", risk: "HIGH", top_kind: "SENSOR", top_event_id: "E" };
          const text = (headline) => {
            const h = { event_id: "E", kind: "SENSOR", facility_id: "X", is_drill: true, headline };
            lookup.hazards = new Map([["E", h]]);
            return sensorReason(f).text;
          };
          return ["DRILL: Bridge sensor anomaly: 0.13 g vs expected under 0.04 g (model)",
            "DRILL: Bridge sensor anomaly: 0.13 g, above its normal band of under 0.04 g (model)",
            "DRILL: Bridge sensor anomaly: 0.57 g, over the 0.20 g threshold",
            "DRILL: Bridge sensor anomaly: 0.57 g, above the 0.20 g alarm level"].map(text);
        }"""
    )
    model = "High - bridge sensor anomaly (DRILL), 0.13 g, above its normal band of under 0.04 g (model)"
    rule = "High - bridge sensor anomaly (DRILL), 0.57 g, above the 0.20 g alarm level"
    assert got == [model, model, rule, rule]
    assert problems == []
