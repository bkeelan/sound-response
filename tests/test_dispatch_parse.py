"""Reply parser contract for the dispatch agent (docs/data-model.md, Agents).

The regexes below are the contract: sql/44 must use these exact strings in REGEXP_EXTRACT, and this file
proves what they do on sample replies. Python `re.search(..., re.ASCII)` stands in for Flink's REGEXP_EXTRACT,
which runs java.util.regex with find() semantics. re.ASCII matters: Java's default `\\s` is ASCII whitespace
only, Python's is Unicode. Every pattern stays in an allow-listed subset both engines read the same way (see
`java_safe`). Flink SQL string literals do not treat backslash as an escape, so the text pasted between the
quotes in sql/44 is the regex as written here.

Parsing is two steps, both in SQL: pull the reply line out of the whole response (REPLY_LINE), then pull
each field out of that line. Fields are never read from the whole response, because the model writes its
reasoning first and that reasoning can name crews, shelters and `DRILL:` in passing.
"""

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
SQL_44 = ROOT / "terraform" / "sound-response" / "sql" / "44-insert-dispatches.sql"

# The last complete line (O1_CREW= with a crew id, then WHY=) anywhere in the response. The greedy `(?s).*`
# makes the last such line win, so a draft in the reasoning loses to the final answer. Requiring a `C-<n>` id
# keeps a closing remark that restates the format (`O1_CREW=<crew id>`) from winning; requiring WHY= means a
# final line cut off by max_tokens is not parsed as a short answer.
REPLY_LINE = r"(?s).*(?:^|\n)([^\r\n]*O1_CREW=C-[0-9]+[^\r\n]*WHY=[^\r\n]*)"
# Drill rows: `DRILL:` must open the reply line and lead straight into O1_CREW=. Leading whitespace, list or
# quote markers and markdown emphasis are tolerated; `Final answer: DRILL: ...` or lower case is not.
DRILL_PREFIX = r"^[\s*`>_-]*(DRILL):[\s*`_]*O1_CREW="
# Real-event rows: any spelling of `drill` anywhere on the reply line marks the row as mislabelled. This fails
# closed: a real-event reason that says "drill" is dropped too, which is the cheaper mistake.
DRILL_MENTION = r"([Dd][Rr][Ii][Ll][Ll])"
CREW = {n: rf"O{n}_CREW=(C-[0-9]+)" for n in (1, 2)}
# Whole minutes followed by the `;` before the shelter: `27.5` or `soon` gives NULL rather than a truncated 27,
# and four digits at most keeps TRY_CAST(... AS INT) from ever overflowing.
ETA_MIN = {n: rf"O{n}_ETA_MIN=([0-9]{{1,4}});" for n in (1, 2)}
# `NONE` means no shelter; sql/44 maps it to NULL with NULLIF.
SHELTER = {n: rf"O{n}_SHELTER=(S-[0-9]+|NONE)" for n in (1, 2)}
# WHY is last on the line, so it runs to the end of the line and may contain `;` and `=`.
WHY = r"WHY=([^\r\n]*)"

FIELD_PATTERNS = [DRILL_PREFIX, DRILL_MENTION, WHY, *CREW.values(), *ETA_MIN.values(), *SHELTER.values()]
ALL_PATTERNS = [REPLY_LINE, *FIELD_PATTERNS]


def extract(pattern: str, text: str | None) -> str | None:
    """REGEXP_EXTRACT(text, pattern, 1): first match anywhere, group 1, NULL when absent."""
    if text is None:
        return None
    m = re.search(pattern, text, re.ASCII)
    return m.group(1) if m else None


def parse(response: str) -> dict | None:
    """What sql/44 computes from one AI_RUN_AGENT response; None when there is no reply line."""
    line = extract(REPLY_LINE, response)
    if line is None:
        return None
    options = []
    for n in (1, 2):
        eta = extract(ETA_MIN[n], line)
        shelter = extract(SHELTER[n], line)
        options.append(
            {
                "crew_id": extract(CREW[n], line),
                "eta_min": int(eta) if eta is not None else None,
                "shelter_id": None if shelter == "NONE" else shelter,
            }
        )
    return {
        "drill_prefixed": extract(DRILL_PREFIX, line) is not None,
        "drill_mentioned": extract(DRILL_MENTION, line) is not None,
        "options": options,
        "reason": extract(WHY, line).strip(" "),  # Flink TRIM removes spaces only
    }


def keep_row(is_drill: bool, response: str) -> bool:
    """sql/44's WHERE for option 1: a parsed line with a crew and an ETA, labelled to match is_drill. A drill
    reply without the `DRILL:` prefix and a real-event reply that says drill are both dropped, so the console
    never shows a mislabelled dispatch. Option 2 is emitted only when its own crew and ETA parse."""
    parsed = parse(response)
    if parsed is None or None in (parsed["options"][0]["crew_id"], parsed["options"][0]["eta_min"]):
        return False
    return parsed["drill_prefixed"] if is_drill else not parsed["drill_mentioned"]


# AI_RUN_AGENT responses from the 2026-12-11 spike for F-080 in env-yxg8dj (raw/s12-spike-replies.md in the
# effort folder). Content-faithful, not byte-for-byte: runs 3 (is_drill=false control) and 4 (crews pre-ranked
# in the task) were decoded from `uv run flink-sql`'s `\n`-escaped printout, run 2 (drill) is a SQL-workspace
# paste whose markdown may have been normalised, and each file ends with an added newline. All three print
# their arithmetic before the line.
REPLIES = ROOT / "tests" / "fixtures" / "dispatch-replies"
SPIKE = {path.stem: path.read_text(encoding="utf-8") for path in sorted(REPLIES.glob("*.txt"))}
SPIKE_OPTIONS = [
    {"crew_id": "C-14", "eta_min": 27, "shelter_id": "S-03"},
    {"crew_id": "C-11", "eta_min": 28, "shelter_id": "S-03"},
]
SPIKE_REASONS = {
    "run-2-drill": "Criticality-1 CLINIC with 69 occupants requires immediate STRUCTURAL crew deployment to the "
    "nearest available units from Brindle Operations Depot",
    "run-3-control": "Garnet Hollow Clinic carries criticality 1 and requires immediate structural crew dispatch "
    "to protect 69 occupants at risk during event EVT-SPIKE-2.",
    "run-4-ranked": "CLINIC F-080 at critical occupancy 69 requires a STRUCTURAL crew and shelter S-03 as the "
    "nearest site with sufficient available spaces to absorb all occupants.",
}
# Run 2's line, the base for the synthetic samples below.
FINAL_LINE = SPIKE["run-2-drill"].strip().splitlines()[-1]
UNPREFIXED = FINAL_LINE.removeprefix("DRILL: ")
RUN_2_REASON = SPIKE_REASONS["run-2-drill"]


@pytest.mark.parametrize("trailing_newline", [True, False], ids=["as stored", "no trailing newline"])
@pytest.mark.parametrize("name", SPIKE_REASONS)
def test_spike_replies_parse(name, trailing_newline):
    response = SPIKE[name] if trailing_newline else SPIKE[name].rstrip("\n")
    drill = name != "run-3-control"
    assert parse(response) == {
        "drill_prefixed": drill,
        "drill_mentioned": drill,
        "options": SPIKE_OPTIONS,
        "reason": SPIKE_REASONS[name],
    }


def test_spike_replies_start_with_reasoning_not_the_line():
    """Why the parser searches the whole response: none of the real replies starts with the line."""
    for name, response in SPIKE.items():
        assert not response.startswith(("DRILL:", "O1_CREW=")), name
        assert len(response.splitlines()) > 20, name


def test_last_complete_line_wins_around_a_real_reply():
    response = (
        "First thought: O1_CREW=C-16 looks closest, checking.\n"
        + SPIKE["run-2-drill"]
        + "\nFormat used: O1_CREW=<crew id>;O1_ETA_MIN=<minutes>;O1_SHELTER=<shelter id>;WHY=<reason>\n"
    )
    parsed = parse(response)
    assert parsed["options"] == SPIKE_OPTIONS and parsed["drill_prefixed"]
    assert parsed["reason"] == RUN_2_REASON


def test_restated_answer_after_the_line_wins_and_fails_closed_for_a_drill():
    """A known limit, pinned: a closing restatement with a real crew id is the last complete line. Without the
    prefix it cannot pass the drill guard, so the row is dropped rather than mislabelled."""
    response = SPIKE["run-2-drill"] + "\nTo summarise: " + UNPREFIXED + "\n"
    assert parse(response)["drill_prefixed"] is False
    assert keep_row(True, response) is False


SAMPLES = {
    "bare line": (FINAL_LINE, True, SPIKE_OPTIONS, RUN_2_REASON),
    "line inside a code fence, with a closing remark": (
        f"Here is my recommendation.\n```\n{FINAL_LINE}\n```\nLet me know if you need more.",
        True,
        SPIKE_OPTIONS,
        RUN_2_REASON,
    ),
    # The bold markers stay on the reason: the console shows them as typed.
    "bold markdown around the line": (f"**{FINAL_LINE}**", True, SPIKE_OPTIONS, RUN_2_REASON + "**"),
    "bold prefix only": ("**DRILL:** " + UNPREFIXED, True, SPIKE_OPTIONS, RUN_2_REASON),
    "list marker": ("- " + FINAL_LINE, True, SPIKE_OPTIONS, RUN_2_REASON),
    "no space after the prefix": ("DRILL:" + UNPREFIXED, True, SPIKE_OPTIONS, RUN_2_REASON),
    # Seen live in 2 of 5 replies of a 5-row AI_RUN_AGENT load test (2026-12-11).
    "double space after the prefix": ("DRILL:  " + UNPREFIXED, True, SPIKE_OPTIONS, RUN_2_REASON),
    "Windows line endings": ("Reasoning first.\r\n" + FINAL_LINE + "\r\n", True, SPIKE_OPTIONS, RUN_2_REASON),
    "draft line in the reasoning loses to the final line": (
        "Draft: O1_CREW=C-16;O1_ETA_MIN=63;O1_SHELTER=S-02;O2_CREW=C-06;O2_ETA_MIN=29;O2_SHELTER=S-02;WHY=draft\n"
        "S-02 is full, revising.\n" + FINAL_LINE,
        True,
        SPIKE_OPTIONS,
        RUN_2_REASON,
    ),
    "no shelter": (
        "DRILL: O1_CREW=C-14;O1_ETA_MIN=27;O1_SHELTER=NONE;O2_CREW=C-11;O2_ETA_MIN=28;O2_SHELTER=NONE;"
        "WHY=no shelter needed",
        True,
        [
            {"crew_id": "C-14", "eta_min": 27, "shelter_id": None},
            {"crew_id": "C-11", "eta_min": 28, "shelter_id": None},
        ],
        "no shelter needed",
    ),
    "only one option": (
        "DRILL: O1_CREW=C-14;O1_ETA_MIN=27;O1_SHELTER=S-03;WHY=only one structural crew is available",
        True,
        [
            {"crew_id": "C-14", "eta_min": 27, "shelter_id": "S-03"},
            {"crew_id": None, "eta_min": None, "shelter_id": None},
        ],
        "only one structural crew is available",
    ),
}


@pytest.mark.parametrize("response,prefixed,options,reason", SAMPLES.values(), ids=SAMPLES.keys())
def test_samples_parse(response, prefixed, options, reason):
    parsed = parse(response)
    assert parsed is not None
    assert parsed["drill_prefixed"] is prefixed
    assert parsed["options"] == options
    assert parsed["reason"] == reason


def test_why_runs_to_end_of_line_and_keeps_semicolons():
    line = FINAL_LINE.split("WHY=")[0] + "WHY=a; b O2_CREW=C-99  "
    parsed = parse(line + "\nThanks.")
    assert parsed["reason"] == "a; b O2_CREW=C-99"
    # Fields come from before WHY=, so a crew named inside the reason does not replace option 2.
    assert parsed["options"][1]["crew_id"] == "C-11"


def test_unicode_space_is_not_whitespace_as_in_java():
    """Java's default `\\s` is ASCII; a no-break space inside the prefix is not tolerated whitespace."""
    assert parse("\u00a0" + FINAL_LINE)["drill_prefixed"] is False
    assert parse(" \t" + FINAL_LINE)["drill_prefixed"] is True


@pytest.mark.parametrize("eta", ["27.5", "soon", "", "12345", "-5"])
def test_eta_that_is_not_whole_minutes_parses_as_null(eta):
    response = FINAL_LINE.replace("O1_ETA_MIN=27;", f"O1_ETA_MIN={eta};")
    assert parse(response)["options"][0]["eta_min"] is None
    assert keep_row(True, response) is False


@pytest.mark.parametrize(
    "is_drill,response,kept",
    [
        (True, SPIKE["run-2-drill"], True),
        (True, SPIKE["run-4-ranked"], True),
        (False, SPIKE["run-3-control"], True),
        (True, SPIKE["run-3-control"], False),
        (False, SPIKE["run-2-drill"], False),
        (True, "no line at all", False),
        (True, "Final answer: " + FINAL_LINE, False),
        (True, "drill: " + UNPREFIXED, False),
        (True, "This is a DRILL: I must prefix the line.\n" + UNPREFIXED, False),
        (True, "DRILL:\n" + UNPREFIXED, False),
        (False, "Final answer: " + FINAL_LINE, False),
        (False, "drill: " + UNPREFIXED, False),
        (False, "**DRILL:** " + UNPREFIXED, False),
        (False, UNPREFIXED.replace("WHY=", "WHY=simulated drill scenario; "), False),
        (False, "This is not a drill.\n" + UNPREFIXED, True),
    ],
    ids=[
        "drill run 2",
        "drill run 4",
        "control run 3",
        "drill, unprefixed run 3",
        "real, prefixed run 2",
        "drill, no line",
        "drill, prefix not first",
        "drill, lower case prefix",
        "drill, DRILL only in the reasoning",
        "drill, prefix on its own line",
        "real, prefix not first",
        "real, lower case prefix",
        "real, bold prefix",
        "real, drill in the reason",
        "real, drill only in the reasoning",
    ],
)
def test_drill_guard(is_drill, response, kept):
    assert keep_row(is_drill, response) is kept


@pytest.mark.parametrize(
    "response",
    [
        "",
        "I could not reach the crews table.",
        # Cut off by max_tokens (the spike hit finish_reason=length at 1024): no WHY=, so no line.
        "Distances...\nDRILL: O1_CREW=C-14;O1_ETA_MIN=27;O1_SHELTER=S-03;O2_CRE",
        # The format restated with placeholders is not an answer.
        "O1_CREW=<crew id>;O1_ETA_MIN=<minutes>;O1_SHELTER=<shelter id>;WHY=<reason>",
    ],
)
def test_no_reply_line(response):
    assert parse(response) is None


def java_safe(pattern: str) -> bool:
    """Allow-list of regex syntax that java.util.regex and Python's re (with re.ASCII) read the same way:
    an optional leading `(?s)`, `(?:` and plain groups, `|`, classes, `{m,n}`, `* + ?` (not possessive or lazy),
    `^`, `.`, and only the escapes `\\r \\n \\s`. No `$` (Java also matches before a final `\\r\\n`), no other
    inline flags, named groups or lookaround, and no `'`, which would end the SQL string literal."""
    p = pattern.removeprefix("(?s)")
    i = 0
    while i < len(p):
        c = p[i]
        if c == "\\":
            if p[i + 1 : i + 2] not in ("r", "n", "s"):
                return False
            i += 2
            continue
        if c == "(" and p[i + 1 : i + 2] == "?" and p[i + 1 : i + 3] != "?:":
            return False
        if c == "{":
            m = re.match(r"\{[0-9]+(,[0-9]+)?\}", p[i:])
            if not m:
                return False
            i += m.end()
            if p[i : i + 1] in ("+", "?"):
                return False
            continue
        if c in "*+?" and p[i + 1 : i + 2] in ("+", "?") and p[i - 1 : i] != "(":
            return False
        if c in "$'":
            return False
        i += 1
    return True


def test_patterns_use_only_syntax_java_and_python_share():
    for pattern in ALL_PATTERNS:
        re.compile(pattern)
        assert java_safe(pattern), pattern


@pytest.mark.parametrize(
    "pattern", [r"(?P<crew>C-1)", r"(?i)drill", r"\w+", r"\d+", r"\bWHY", r"a\Z", r"a$", r"a++", r"a*?", r"(?<=a)b"]
)
def test_java_safe_rejects(pattern):
    assert not java_safe(pattern)


@pytest.mark.skipif(not SQL_44.exists(), reason="sql/44 not written yet")
def test_sql_44_uses_the_contract_patterns():
    """Required sql/44 style: each pattern as its own literal, not assembled with CONCAT, so this test can see
    it. REPLY_LINE is applied to the agent's response and every field pattern to the extracted `reply_line`
    column, never to the whole response. Patterns inside `--` comments do not count."""
    sql = re.sub(r"--[^\n]*", "", SQL_44.read_text(encoding="utf-8"))
    assert re.search(rf"REGEXP_EXTRACT\(\s*\w+\s*,\s*'{re.escape(REPLY_LINE)}'\s*,\s*1\s*\)", sql)
    for pattern in FIELD_PATTERNS:
        assert re.search(rf"REGEXP_EXTRACT\(\s*reply_line\s*,\s*'{re.escape(pattern)}'\s*,\s*1\s*\)", sql), pattern
