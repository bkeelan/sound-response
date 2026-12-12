"""Reply parser contract for the situation-report agent (docs/data-model.md, Agents).

Same method as tests/test_dispatch_parse.py: the regexes below are the contract, sql/49 must paste these exact
strings into REGEXP_EXTRACT, and Python `re.search(..., re.ASCII)` stands in for Flink's java.util.regex find().
The patterns are held to the same Java/Python-shared syntax subset (`java_safe` from the dispatch test).

Two steps, both in SQL: the reply line out of the whole response (REPLY_LINE), then each field out of that
line. The stored report is the text after SITREP=, with `DRILL: ` put back in front when is_drill, so the
column begins with exactly that prefix however the model decorated its line.
"""

import csv
import re
from pathlib import Path

import pytest

from tests.test_dispatch_parse import java_safe

ROOT = Path(__file__).resolve().parent.parent
SQL_DIR = ROOT / "terraform" / "sound-response" / "sql"
SQL_49 = SQL_DIR / "49-insert-sitreps.sql"
AGENT_48 = SQL_DIR / "48-agent-sitrep.sql"

# The last line holding SITREP= followed by an NWS zone code (two letters, Z, three digits). Requiring the code
# keeps a restated format line (`SITREP=Zone <zone code>: ...`) from winning over the real one.
REPLY_LINE = r"(?s).*(?:^|\n)([^\r\n]*SITREP=[^\r\n]*[A-Z]{2}Z[0-9]{3}[^\r\n]*)"
DRILL_PREFIX = r"^[\s*`>_-]*(DRILL):[\s*`_]*SITREP="
DRILL_MENTION = r"([Dd][Rr][Ii][Ll][Ll])"
REPORT = r"SITREP=([^\r\n]*)"
FIELD_PATTERNS = [DRILL_PREFIX, DRILL_MENTION, REPORT]
ALL_PATTERNS = [REPLY_LINE, *FIELD_PATTERNS]


def extract(pattern: str, text: str | None) -> str | None:
    if text is None:
        return None
    m = re.search(pattern, text, re.ASCII)
    return m.group(1) if m else None


def stored_report(is_drill: bool, response: str) -> str | None:
    """The `report` sql/49 writes for one response, or None when the WHERE drops the reply."""
    line = extract(REPLY_LINE, response)
    if line is None:
        return None
    text = extract(REPORT, line).strip(" ")  # Flink TRIM removes spaces only
    if text == "":
        return None
    if is_drill and extract(DRILL_PREFIX, line) is None:
        return None
    if not is_drill and extract(DRILL_MENTION, line) is not None:
        return None
    return f"DRILL: {text}" if is_drill else text


DRILL_TEXT = "Zone WAZ316: 4 facilities are at HIGH risk with 312 people exposed. 180 shelter spaces remain open."
REAL_TEXT = "Zone WAZ309: 1 facility is at HIGH risk with 40 people exposed. 0 shelter spaces are open."


@pytest.mark.parametrize(
    ("is_drill", "response", "expected"),
    [
        (True, f"DRILL: SITREP={DRILL_TEXT}", f"DRILL: {DRILL_TEXT}"),
        (True, f"DRILL: SITREP={DRILL_TEXT}\n", f"DRILL: {DRILL_TEXT}"),
        # Markdown and reasoning around the line are tolerated; the prefix still opens the line.
        (True, f"The counts are given.\n\n**DRILL:** SITREP={DRILL_TEXT}", f"DRILL: {DRILL_TEXT}"),
        (True, f"> DRILL: SITREP={DRILL_TEXT}", f"DRILL: {DRILL_TEXT}"),
        (False, f"SITREP={REAL_TEXT}", REAL_TEXT),
        # The last complete line wins over a draft in the reasoning.
        (False, f"SITREP=Zone WAZ309: draft.\nSITREP={REAL_TEXT}", REAL_TEXT),
    ],
)
def test_replies_parse(is_drill, response, expected):
    assert stored_report(is_drill, response) == expected


@pytest.mark.parametrize(
    ("is_drill", "response"),
    [
        (True, f"SITREP={DRILL_TEXT}"),  # drill reply without the prefix
        (True, f"Final answer: DRILL: SITREP={DRILL_TEXT}"),  # prefix not opening the line
        (True, f"drill: SITREP={DRILL_TEXT}"),  # lower case
        (False, f"DRILL: SITREP={REAL_TEXT}"),  # real zone labelled a drill
        (False, "SITREP=Zone WAZ309: this is not a drill."),  # real report that mentions drill at all
        (False, "SITREP="),  # empty
        (False, "Zone WAZ309: 1 facility is at HIGH risk."),  # no marker
        (True, "DRILL: SITREP=Zone <zone code>: <one or two sentences>"),  # restated format, no zone code
        (False, ""),
    ],
)
def test_bad_replies_are_dropped(is_drill, response):
    assert stored_report(is_drill, response) is None


def test_a_bare_zone_label_is_kept():
    # It carries a zone code, so it parses and the WHERE keeps a report that is only the label. Accepted: an
    # empty-looking report is visible in the console, and the agent log shows why, rather than vanishing.
    assert stored_report(False, "SITREP=Zone WAZ309:   ") == "Zone WAZ309:"


def test_restated_format_after_the_real_line_does_not_win():
    response = f"DRILL: SITREP={DRILL_TEXT}\nThe format was SITREP=Zone <zone code>: <one or two sentences>"
    assert stored_report(True, response) == f"DRILL: {DRILL_TEXT}"


def test_patterns_use_only_syntax_java_and_python_share():
    for pattern in ALL_PATTERNS:
        assert java_safe(pattern), pattern


def test_every_facility_zone_matches_the_reply_line_zone_pattern():
    # REPLY_LINE requires the zone code; a zone outside that shape would make every report for it drop.
    with (ROOT / "data" / "facilities.csv").open(encoding="utf-8", newline="") as f:
        zones = {row["nws_zone"] for row in csv.DictReader(f)}
    assert zones and all(re.fullmatch(r"[A-Z]{2}Z[0-9]{3}", z) for z in zones), zones


def test_sql_49_uses_the_contract_patterns():
    sql = re.sub(r"--[^\n]*", "", SQL_49.read_text(encoding="utf-8"))
    assert re.search(rf"REGEXP_EXTRACT\(\s*\w+\s*,\s*'{re.escape(REPLY_LINE)}'\s*,\s*1\s*\)", sql)
    for pattern in FIELD_PATTERNS:
        assert re.search(rf"REGEXP_EXTRACT\(\s*reply_line\s*,\s*'{re.escape(pattern)}'\s*,\s*1\s*\)", sql), pattern
    # The guard and the stored prefix: the column begins with `DRILL: ` exactly when is_drill.
    assert "CASE WHEN is_drill THEN drill_prefix IS NOT NULL ELSE drill_mention IS NULL END" in sql
    assert "CASE WHEN is_drill THEN CONCAT('DRILL: ', report_text) ELSE report_text END AS report" in sql
    assert "'sitrep_agent'" in sql


def test_agent_prompt_states_the_line_and_the_drill_rule():
    agent = AGENT_48.read_text(encoding="utf-8")
    assert "USING MODEL dispatch_model" in agent and "USING TOOLS" not in agent
    assert "SITREP=Zone <zone code>: <one or two sentences>" in agent
    assert "begin that line with the exact text DRILL: followed by a space" in agent
    assert "never use the word drill" in agent
    assert "FICTIONAL" in agent and "never name real agencies" in agent


def test_trigger_levels_are_the_first_high_and_each_doubling():
    # A report per level, not per count: WAZ316 holds 59 facilities, so a report per HIGH would repeat the cards.
    sql = re.sub(r"--[^\n]*", "", (SQL_DIR / "48-insert-sitrep-triggers.sql").read_text(encoding="utf-8"))
    levels = [int(a) for a, b in re.findall(r"WHEN facilities_high >= (\d+) THEN (\d+)", sql) if a == b]
    assert levels == [16, 8, 4, 2], levels  # checked highest first; anything above 0 falls to ELSE 1
    assert "ELSE 1" in sql and "WHERE facilities_high > 0" in sql
