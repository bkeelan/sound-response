"""One shared forbidden-phrase list for everything a person or an agent reads.

Why one list: the wording rules (EOC staff decide, a flagged reading is not damage, "normal band" and "alarm level",
cards are recommendations) used to be pinned by scattered phrase loops. Here each regex names the scopes it applies to.

Scopes: P = text an agent reads (prompts in sql/42 and sql/48, task text in sql/44 and sql/47, the sensor headline in
sql/29), U = display strings in scripts/static, D = README.md and docs/*.md. Comments, fenced code blocks and code
identifiers are skipped, because a comment may name a word in order to deny it (sql/29 says "nothing here predicts") and
identifiers such as `dispatch_requests` and `ML_DETECT_ANOMALIES` are not prose. A prompt states the positive
instruction; this test is what bans the words, so a prompt cannot list them.
"""

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
SQL = ROOT / "terraform" / "sound-response" / "sql"
STATIC = ROOT / "scripts" / "static"

IC = re.IGNORECASE
LIMITS = r"\b(limit|threshold|ceiling)\b"

# (id, pattern, flags, scopes)
RULES = [
    (1, r"\bpredict(s|ed|ion|ive)?\b", IC, "PUD"),
    (2, r"early[- ]warning", IC, "PUD"),
    (3, r"before the earth ?quake", IC, "PUD"),
    (4, r"earthquake detected|detects? (an? )?earthquake", IC, "PUD"),
    (5, r"\bdispatched\b", IC, "PD"),
    (6, r"\bconfirm(s|ed|ing)?\b", IC, "PUD"),
    (7, r"\bdetected\b", IC, "PD"),
    (8, r"\bdamaged? (facilit|bridge|site)", IC, "PD"),
    (
        9,
        LIMITS
        + r"[^.\n]{0,60}\d\s?g\b|\d\s?g\b[^.\n]{0,60}"
        + LIMITS
        + r"|\bstated limit\b|\(threshold\)|\bexpected (band|ceiling|upper bound|under)\b",
        IC,
        "PUD",
    ),
    (10, r"\bcriticality[- ]?[123]\b", IC, "UD"),
    (11, r"\bstructural crew\b|crew dispatch", IC, "PD"),
    (13, r"\bduty[- ]officers?\b|\bdispatchers?\b|\boperators?\b", IC, "PUD"),
    (
        14,
        r"\bthe (AI )?agent (chooses?|chose|picks?|proposes?) (the |two |its )?(crews?|options?|plan)\b"
        r"|\bproposes crews\b|\bdeciding factor\b",
        IC,
        "PUD",
    ),
    (15, r"\bunprompted\b|\bwithout anyone asking\b", IC, "D"),
    (17, r"\breimburse|sites? back in service sooner|a crew that arrives", IC, "D"),
    (19, r"\bzone reports?\b", IC, "UD"),
    (21, r"\bdispatch(ed)? cards?\b", IC, "UD"),
    (22, r"\bAI agent\b", IC, "UD"),
]
# Case-sensitive or file-limited rules.
README_ONLY = [(18, r"\bRTCE\b", 0)]
UI_ONLY = [(20, r"\b(OK|WATCH)\b(?![ ]*:)", 0)]
BACKTICK_BLIND = {10}  # a regex on display wording ignores `code` spans in Markdown


def _sql_text(name: str) -> str:
    """The file without `--` comment lines."""
    lines = (SQL / name).read_text(encoding="utf-8").splitlines()
    return "\n".join(line for line in lines if not line.lstrip().startswith("--"))


def _prompt(name: str) -> str:
    return re.search(r"USING PROMPT '(.*?)'\s*\n(?:USING TOOLS|WITH)", _sql_text(name), re.S).group(1)


def _task(name: str) -> str:
    code = _sql_text(name)
    return re.search(r"LATERAL TABLE\(AI_RUN_AGENT\((.*?)'dispatch_agent_log'", code, re.S).group(1)


def _headline() -> str:
    return re.search(
        r"CONCAT\(((?:(?!AS headline).)*)AS headline", _sql_text("29-insert-sensor-hazards.sql"), re.S
    ).group(1)


def _p_sources() -> dict[str, str]:
    return {
        "sql/29 headline": _headline(),
        "sql/42 prompt": _prompt("42-agent-dispatch.sql"),
        "sql/44 task": _task("44-insert-dispatches.sql"),
        "sql/47 task": _task("47-insert-replanned-dispatches.sql"),
        "sql/48 prompt": _prompt("48-agent-sitrep.sql"),
    }


def _static_sources() -> dict[str, str]:
    out = {}
    for name in ("app.js", "index.html"):
        text = (STATIC / name).read_text(encoding="utf-8")
        text = re.sub(r"<!--.*?-->", "", text, flags=re.S)
        lines = [ln for ln in text.splitlines() if not ln.lstrip().startswith(("//", "*", "/*"))]
        out[f"static/{name}"] = "\n".join(lines)
    return out


def _doc_sources() -> dict[str, str]:
    out = {}
    for path in [ROOT / "README.md", *sorted((ROOT / "docs").glob("*.md"))]:
        text = re.sub(r"<!--.*?-->", "", path.read_text(encoding="utf-8"), flags=re.S)
        text = re.sub(r"^(```|~~~).*?^\1", "", text, flags=re.S | re.M)
        out[path.relative_to(ROOT).as_posix()] = text
    return out


def _hits(scope: str, sources: dict[str, str]) -> list[str]:
    rules = [(i, p, f) for i, p, f, s in RULES if scope in s]
    if scope == "U":
        rules += UI_ONLY
    found = []
    for name, text in sources.items():
        local = rules + (README_ONLY if name == "README.md" else [])
        for number, pattern, flags in local:
            for n, line in enumerate(text.splitlines(), 1):
                if number in BACKTICK_BLIND:
                    line = re.sub(r"`[^`]*`", "", line)
                if re.search(pattern, line, flags):
                    found.append(f"#{number} {name} (text line {n}): {line.strip()[:90]}")
        if scope == "D":  # #16: "faster than" and Anchorage in one sentence
            for sentence in re.split(r"(?<=[.!?])\s+", re.sub(r"\s+", " ", text)):
                if re.search(r"faster than", sentence, IC) and re.search(r"Anchorage|Alaska", sentence, IC):
                    found.append(f"#16 {name}: {sentence[:90]}")
    return found


XFAIL = "docs/console slices pending"


@pytest.mark.parametrize(
    "scope, sources",
    [
        pytest.param("P", _p_sources, id="agent-text"),
        pytest.param("U", _static_sources, id="console-ui", marks=pytest.mark.xfail(strict=False, reason=XFAIL)),
        pytest.param("D", _doc_sources, id="readme-and-docs", marks=pytest.mark.xfail(strict=False, reason=XFAIL)),
    ],
)
def test_no_forbidden_phrase(scope, sources):
    found = _hits(scope, sources())
    assert not found, "\n".join(found)


def test_the_rules_catch_the_old_wording():
    old = [
        "0.13 g vs expected under 0.04 g (model)",
        "over the 0.20 g threshold",
        "quotes its stated limit",
        "duty officer",
    ]
    assert all(_hits("P", {"x": text}) for text in old)


def _recommend(text: str) -> bool:
    return bool(re.search(r"\brecommend(s|ed|ation)?\b", text.replace("recommended_at", "")))


@pytest.mark.parametrize("name", ["sql/42 prompt", "sql/44 task", "sql/47 task"])
def test_the_dispatch_agent_is_told_to_recommend(name):
    assert _recommend(_p_sources()[name])


@pytest.mark.parametrize("name", ["sql/42 prompt", "sql/44 task", "sql/47 task"])
def test_a_sensor_card_reason_is_a_recommended_inspection_against_the_normal_band(name):
    text = " ".join(_p_sources()[name].split())
    assert "recommended post-earthquake inspection" in text
    assert "normal band" in text and "0.20 g alarm level" in text


def test_a_drill_reply_is_told_to_start_with_drill():
    assert "begin that line with the exact text DRILL: followed by a space" in _prompt("42-agent-dispatch.sql")
    assert "begin that line with the exact text DRILL: followed by a space" in _prompt("48-agent-sitrep.sql")
