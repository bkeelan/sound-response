"""The data contract (docs/data-model.md) and the CREATE TABLE statements in sql/ must agree.
Seed of the DRILL-invariant test: later tickets add derived tables and they are held to it here."""

import re
from pathlib import Path

from scripts import exposure, setup_rtce

ROOT = Path(__file__).resolve().parent.parent
SQL_DIR = ROOT / "terraform" / "sound-response" / "sql"
MODEL = (ROOT / "docs" / "data-model.md").read_text(encoding="utf-8")
CREATE = re.compile(
    r"CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?`?(\w+)`?\s*\((.*)\)\s*(?:DISTRIBUTED.*?)?WITH\s*\((.*?)\)\s*;",
    re.S | re.I,
)
# Materialized tables: the column list, then WITH (...), then START_MODE / AS before the query.
MATERIALIZED = re.compile(
    r"CREATE\s+OR\s+ALTER\s+MATERIALIZED\s+TABLE\s+`?(\w+)`?\s*\((.*?)\)\s*DISTRIBUTED.*?WITH\s*\((.*?)\)\s*START_MODE",
    re.S | re.I,
)


# Tables whose schema and format are dictated by Confluent, not by this repo's conventions.
FIXED_SCHEMA = {
    # AI_RUN_AGENT's system log table: Confluent's monitoring docs fix its columns (no key, no source/is_drill) and
    # it is a plain Avro append topic.
    "dispatch_agent_log": "AI_RUN_AGENT log schema is fixed by Confluent",
}


def _tables() -> dict[str, tuple[str, str]]:
    found = {}
    for path in sorted(SQL_DIR.glob("*.sql")):
        text = path.read_text(encoding="utf-8")
        declared = CREATE.findall(text) + MATERIALIZED.findall(text)
        for name, columns, options in declared:
            found[name] = (columns, options)
        # An INSERT (30) or a CREATE MODEL / TOOL / AGENT (40-42) declares no table.
        assert declared or re.search(r"^(?:INSERT\s+INTO|CREATE\s+(?:MODEL|TOOL|AGENT)\b)", text, re.M | re.I), (
            f"{path.name} has nothing the contract test can parse"
        )
    return found


def _model_tables(heading: str) -> list[str]:
    """First-column topic names of the markdown table under a `## heading`."""
    section = MODEL.split(f"## {heading}", 1)[1].split("\n## ", 1)[0]
    return re.findall(r"^\| `(\w+)` \|", section, re.M)


def _has_column(columns: str, name: str) -> bool:
    return re.search(rf"^\s*`?{name}`?\s+\w", columns, re.M) is not None


def test_every_table_uses_raw_keys_and_registry_values():
    for name, (_, options) in _tables().items():
        if name in FIXED_SCHEMA:
            continue
        assert "'key.format' = 'raw'" in options, name
        assert "'value.format' = 'avro-registry'" in options, name


def test_drill_columns_on_hazard_events_and_derived_tables():
    tables = _tables()
    required = {"hazard_events", *_model_tables("Derived tables (Flink)")}
    for name in required & tables.keys():  # derived tables arrive with later tickets
        columns = tables[name][0]
        assert _has_column(columns, "source") and _has_column(columns, "is_drill"), name
    assert "hazard_events" in tables
    assert re.search(r"source\s+STRING\s+NOT NULL", tables["hazard_events"][0])
    assert re.search(r"is_drill\s+BOOLEAN\s+NOT NULL", tables["hazard_events"][0])


def test_source_topics_match_the_data_model():
    assert set(_model_tables("Source topics")) == {n for n in _tables() if n in _model_tables("Source topics")}
    sql_sources = {p.stem.split("-", 2)[2].replace("-", "_") for p in SQL_DIR.glob("2*-source-*.sql")}
    assert sql_sources == set(_model_tables("Source topics"))


def test_changelog_mode_follows_the_primary_key():
    for name, (columns, options) in _tables().items():
        if name in FIXED_SCHEMA:
            continue
        upsert = "PRIMARY KEY" in columns
        assert f"'changelog.mode' = '{'upsert' if upsert else 'append'}'" in options, name


def test_newest_first_topics_are_versioned_upserts_with_as_of():
    tables = _tables()
    for topic, column in setup_rtce.NEWEST_FIRST.items():
        assert "PRIMARY KEY" in tables[topic][0] and _has_column(tables[topic][0], column), topic


def test_every_derived_table_in_sql_is_a_model_table_with_drill_columns():
    derived = set(_model_tables("Derived tables (Flink)"))
    present = {n for n in _tables() if n in derived}
    # Flink-built tables arrive ticket by ticket; the ones shipped so far must be found by the parser.
    assert {"facility_exposure", "facility_state", "zone_impact"} <= present
    for name in present:
        columns = _tables()[name][0]
        assert _has_column(columns, "source") and _has_column(columns, "is_drill"), name


def test_derived_columns_listed_in_the_model_exist_in_sql():
    section = MODEL.split("## Derived tables (Flink)", 1)[1].split("\n## ", 1)[0]
    for name in ("facility_exposure", "facility_state", "zone_impact"):
        row = next(line for line in section.splitlines() if line.startswith(f"| `{name}` |"))
        for column in re.findall(r"`(\w+)`", row.split("|")[4]):
            if column in ("NONE", "LOW", "HIGH", "OK", "WATCH"):
                continue
            assert _has_column(_tables()[name][0], column), f"{name}.{column}"


def test_exposure_constant_and_earth_radius_match_scripts_exposure():
    sql = (SQL_DIR / "31-facility-exposure.sql").read_text(encoding="utf-8")
    sql_constants = set(re.findall(r"0\.5 \* magnitude - ([\d.]+)", sql))
    py_constant = re.search(
        r"0\.5 \* magnitude - ([\d.]+)", (ROOT / "scripts" / "exposure.py").read_text(encoding="utf-8")
    )
    assert py_constant and sql_constants == {py_constant.group(1)}
    assert exposure.exposure_radius_km(6.1) == 10 ** (0.5 * 6.1 - float(py_constant.group(1)))
    assert "1.55" in MODEL
    assert re.search(r"2 \* ([\d.]+) \* ASIN", sql).group(1) == str(exposure.EARTH_RADIUS_KM)


def test_lightning_newest_first_matches_terraform_outputs():
    outputs = (ROOT / "terraform" / "sound-response" / "outputs.tf").read_text(encoding="utf-8")
    block = re.search(r'output "newest_first_topics" \{\s*value\s*=\s*\[(.*?)\]', outputs, re.S).group(1)
    assert set(re.findall(r'"(\w+)"', block)) == set(setup_rtce.NEWEST_FIRST)
    main = (ROOT / "terraform" / "sound-response" / "main.tf").read_text(encoding="utf-8")
    for topic in ("facility_state", "zone_impact"):
        assert re.search(rf"^\s+{topic}\s+= \"", main, re.M), topic


# --- DRILL invariant over every statement -----------------------------------------------------------------
# docs/data-model.md scopes the invariant to hazard_events and every derived table; it exempts no source
# topic by name, so these exemptions are inferred from its Source topics table and listed one by one:
# a new table must carry both columns or be added here with a reason.
EXEMPT_COLUMNS = {
    # "The real feeds write only hazard_raw": a verbatim payload; is_drill is decided at normalization (30).
    "hazard_raw": ({"is_drill"}, "verbatim real-feed payload, is_drill is derived in hazard_events"),
    # The data model lists decisions with is_drill only; the console echoes it from the dispatch.
    "decisions": ({"source"}, "operator decision, listed in the data model with is_drill only"),
    # Geometry plus crew status per facility, no event: source and is_drill arrive on dispatch_requests.
    "facility_crew_ranking": ({"source", "is_drill"}, "standing per-facility crew ranking, not tied to an event"),
    # Simulated world state, not events: the data model gives them neither column.
    **{
        t: ({"source", "is_drill"}, "simulated world state, not an event stream")
        for t in ("facilities", "crews", "crew_telemetry", "shelter_inventory", "structure_telemetry")
    },
}
ANY_CREATE = re.compile(
    r"CREATE\s+(?:OR\s+ALTER\s+)?(?:MATERIALIZED\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?`?(\w+)", re.I
)
ANY_INSERT = re.compile(r"^INSERT\s+INTO\s+`?(\w+)`?", re.I | re.M)
UNION_ALL = re.compile(r"\bUNION\s+ALL\b", re.I)


def _code(text: str) -> str:
    return re.sub(r"--[^\n]*", "", text)  # comments hold apostrophes and parens that would confuse the masker


def _mask_nested(text: str) -> str:
    """Same length as text, with everything inside parentheses and string literals blanked, so a keyword
    still visible in it is a top-level one."""
    out, depth, quote = [], 0, False
    for ch in text:
        if ch == "'":
            quote = not quote
            out.append(" ")
        elif quote:
            out.append(" ")
        else:
            opened = depth > 0
            depth += (ch == "(") - (ch == ")")
            out.append(ch if not (opened or depth) or ch == "\n" else " ")
    return "".join(out)


def _branches(stmt: str) -> list[str]:
    """Split on top-level UNION ALL (CTE bodies and subqueries are parenthesised, so they never split)."""
    cuts = [(m.start(), m.end()) for m in UNION_ALL.finditer(_mask_nested(stmt))]
    bounds = [0, *[x for cut in cuts for x in cut], len(stmt)]
    return [stmt[a:b] for a, b in zip(bounds[::2], bounds[1::2], strict=True)]


def _output_columns(branch: str) -> set[str]:
    """Output names of a branch's top-level select list: the last identifier of each item (alias or column)."""
    masked = _mask_nested(branch)
    start = [m.end() for m in re.finditer(r"\bSELECT\b", masked, re.I)][-1]
    end = start + re.search(r"\bFROM\b", masked[start:], re.I).start()
    names = set()
    for item in masked[start:end].split(","):
        words = re.findall(r"[\w`]+", item)
        if words:
            names.add(words[-1].strip("`").lower())
    return names


def _split_statements(text: str) -> list[str]:
    """Split on `;` outside string literals: dispatch parsing patterns and prompts contain `;` inside quotes."""
    parts, start, quote = [], 0, False
    for i, ch in enumerate(text):
        if ch == "'":
            quote = not quote
        elif ch == ";" and not quote:
            parts.append(text[start:i])
            start = i + 1
    return [*parts, text[start:]]


def _inserts() -> list[tuple[str, str, str]]:
    found = []
    for path in sorted(SQL_DIR.glob("*.sql")):
        for stmt in _split_statements(_code(path.read_text(encoding="utf-8"))):
            if m := ANY_INSERT.search(stmt):
                found.append((path.name, m.group(1), stmt))
    return found


def test_every_create_statement_is_parsed():
    # _tables() feeds the column checks; a CREATE its regexes miss would silently escape them.
    declared = {n for p in SQL_DIR.glob("*.sql") for n in ANY_CREATE.findall(_code(p.read_text(encoding="utf-8")))}
    assert declared == set(_tables())


def test_every_created_table_carries_source_and_is_drill_unless_exempt():
    for name, (columns, _) in _tables().items():
        if name in FIXED_SCHEMA:
            continue
        exempt = EXEMPT_COLUMNS.get(name, (set(), ""))[0]
        for column in ("source", "is_drill"):
            assert column in exempt or _has_column(columns, column), f"{name} lacks {column}"


def test_exemptions_name_real_tables_and_are_not_stale():
    tables = _tables()
    for name, (exempt, reason) in EXEMPT_COLUMNS.items():
        assert name in tables and reason, name
        for column in exempt:
            assert not _has_column(tables[name][0], column), f"{name} now has {column}; drop the exemption"


def test_every_insert_target_carries_both_columns_in_ddl_and_in_every_select_branch():
    inserts = _inserts()
    assert inserts, "no INSERT found; the parser or the SQL moved"
    for filename, target, stmt in inserts:
        assert target not in EXEMPT_COLUMNS, f"{filename}: INSERT into exempt table {target}"
        # The target DDL alone is not sound: an INSERT without a column list is positional, so a UNION
        # branch that drops is_drill still compiles whenever the types line up. Each branch of the final
        # query must also name both columns in its own select list.
        columns = _tables()[target][0]
        for column in ("source", "is_drill"):
            assert _has_column(columns, column), f"{filename}: {target} DDL lacks {column}"
            for i, branch in enumerate(_branches(stmt)):
                assert column in _output_columns(branch), f"{filename}: {target} branch {i} lacks {column}"


def test_replan_tables_keep_the_drill_columns_and_dispatches_keeps_both_times():
    tables = _tables()
    for name in ("stale_dispatches", "replan_requests", "dispatches"):
        assert re.search(r"source\s+STRING\s+NOT NULL", tables[name][0]), name
        assert re.search(r"is_drill\s+BOOLEAN\s+NOT NULL", tables[name][0]), name
    # flagged_at = facility HIGH time, recommended_at = card write time (docs/data-model.md).
    assert _has_column(tables["dispatches"][0], "flagged_at") and _has_column(tables["dispatches"][0], "recommended_at")
    assert "PRIMARY KEY" in tables["stale_dispatches"][0] and "PRIMARY KEY" not in tables["replan_requests"][0]


def test_sitrep_tables_keep_the_drill_columns_and_the_served_contract():
    tables = _tables()
    for name in ("sitrep_triggers", "sitrep_requests", "sitreps"):
        assert re.search(r"source\s+STRING\s+NOT NULL", tables[name][0]), name
        assert re.search(r"is_drill\s+BOOLEAN\s+NOT NULL", tables[name][0]), name
    # One current report per zone: upsert keyed by `key`, with the columns the console reads.
    sitreps = tables["sitreps"][0]
    assert "PRIMARY KEY (`key`)" in sitreps
    for column in (
        "nws_zone",
        "report",
        "facilities_high",
        "people_exposed",
        "shelter_spaces",
        "open_cards",
        "written_at",
    ):
        assert _has_column(sitreps, column), column
    # AI_RUN_AGENT needs an append-only queue; the trigger table is the upsert "first seen" step before it.
    assert "PRIMARY KEY" in tables["sitrep_triggers"][0] and "PRIMARY KEY" not in tables["sitrep_requests"][0]


def test_sitreps_is_served_without_touching_the_dispatch_lightning_resource():
    main = (ROOT / "terraform" / "sound-response" / "main.tf").read_text(encoding="utf-8")
    # `served` (which the dispatch INSERTs depend on) keeps the pipeline map; sitreps has its own resource and
    # still reaches the served_topics output through lightning_topics.
    assert re.search(r'resource "confluent_rtce_topic" "served" \{\s*for_each = local\.pipeline_lightning_topics', main)
    assert re.search(r'resource "confluent_rtce_topic" "sitreps" \{\s*for_each = local\.sitrep_lightning_topics', main)
    assert "lightning_topics = merge(local.pipeline_lightning_topics, local.sitrep_lightning_topics)" in main
    description = re.search(r'^\s+sitreps = "([^"]*)"', main, re.M).group(1)
    assert len(description) <= 256
    # No existing resource may wait on a sitrep resource: a sitrep failure must not block the dispatch pipeline.
    for block in re.findall(r'resource "[^"]+" "(?!sitrep|insert_sitrep)\w+" \{.*?\n\}', main, re.S):
        depends_on = block.split("depends_on", 1)[1] if "depends_on" in block else ""
        assert "sitrep" not in depends_on, block[:80]


def test_every_sql_file_holds_one_statement_with_a_sound_statement_name():
    main = (ROOT / "terraform" / "sound-response" / "main.tf").read_text(encoding="utf-8")
    for path in sorted(SQL_DIR.glob("*.sql")):
        statements = [s for s in _split_statements(_code(path.read_text(encoding="utf-8"))) if s.strip()]
        assert len(statements) == 1, path.name
    for path in sorted(SQL_DIR.glob("4[5-9]-*.sql")):
        block = re.search(rf'statement_name\s*=\s*"([^"]+)"\s*\n\s*statement\s*=\s*file\("[^"]*/{path.name}"\)', main)
        assert block and block.group(1).startswith("sound-"), path.name
