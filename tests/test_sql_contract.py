"""The data contract (docs/data-model.md) and the CREATE TABLE statements in sql/ must agree.
Seed of the DRILL-invariant test: later tickets add derived tables and they are held to it here."""

import re
from pathlib import Path

from scripts import exposure, setup_rtce
from scripts.drill import sensor_event_id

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
    for name, (columns, options) in _tables().items():
        if name in FIXED_SCHEMA:
            continue
        assert "'key.format' = 'raw'" in options, name
        # Confluent rejects a raw key on any column name but `key` (only at deploy time, so check it here).
        assert _has_column(columns, "key"), name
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
    for name in ("facility_exposure", "facility_state", "zone_impact", "impacted_facilities", "dispatch_candidates"):
        row = next(line for line in section.splitlines() if line.startswith(f"| `{name}` |"))
        for column in re.findall(r"`(\w+)`", row.split("|")[4]):
            if column in ("NONE", "LOW", "HIGH", "OK", "WATCH"):
                continue
            assert _has_column(_tables()[name][0], column), f"{name}.{column}"


def test_exposure_constant_and_earth_radius_match_scripts_exposure():
    sql = (SQL_DIR / "31-facility-exposure.sql").read_text(encoding="utf-8")
    sql_constants = set(re.findall(r"0\.5 \* (?:q\.)?magnitude - ([\d.]+)", _code(sql)))  # comments keep the old number
    py_constant = re.search(
        r"0\.5 \* magnitude - ([\d.]+)", (ROOT / "scripts" / "exposure.py").read_text(encoding="utf-8")
    )
    assert py_constant and sql_constants == {py_constant.group(1)}
    assert exposure.exposure_radius_km(6.1) == 10 ** (0.5 * 6.1 - float(py_constant.group(1)))
    assert "1.55" in MODEL
    assert re.search(r"2 \* ([\d.]+) \* ASIN", sql).group(1) == str(exposure.EARTH_RADIUS_KM)


def test_facility_exposure_has_a_low_sensor_branch_reading_uncommitted():
    code = _code((SQL_DIR / "31-facility-exposure.sql").read_text(encoding="utf-8"))
    flat = " ".join(code.split())
    hint = "FROM hazard_events /*+ OPTIONS('kafka.consumer.isolation-level' = 'read-uncommitted') */"
    assert flat.count(hint) == 2 and flat.count("FROM hazard_events") == 2
    assert "facility_id, CAST(`$rowtime`" in flat
    assert "JOIN facilities f ON f.`key` = l.facility_id WHERE l.kind = 'SENSOR' AND l.facility_id IS NOT NULL" in flat
    assert "CAST('LOW' AS STRING) AS base_exposure, CAST(NULL AS STRING) AS detail FROM sensors" in flat
    assert exposure.sensor_exposure() == "LOW"
    # DRILL invariant: both projections pass the hazard row's source and is_drill through; a literal such as
    # FALSE AS is_drill would compile and hide a drill.
    assert "SELECT l.event_id, f.`key` AS facility_id, l.kind, l.source, l.is_drill, l.exposed_at, l.expires_at" in flat
    assert "SELECT event_id, facility_id, kind, source, is_drill, CAST(NULL AS DOUBLE) AS distance_km" in flat


def _quake_branch_of_candidates() -> str:
    code = _code((SQL_DIR / "31-facility-exposure.sql").read_text(encoding="utf-8"))
    body = re.search(r"\bcandidates AS \((.*)\)\s*SELECT\s+CONCAT", code, re.S).group(1)
    return " ".join(_branches(body)[0].split())


def _code_flat() -> str:
    return " ".join(_code((SQL_DIR / "31-facility-exposure.sql").read_text(encoding="utf-8")).split())


def test_sensor_raise_window_and_is_drill_join_match_scripts_exposure():
    raised = re.search(r"raised AS \((.*?)\), candidates AS", _code_flat()).group(1).strip()
    before, after = exposure.SENSOR_WINDOW_MIN
    window = f"BETWEEN q.occurred_at - INTERVAL '{before}' MINUTE AND q.occurred_at + INTERVAL '{after}' MINUTE"
    assert f"s.occurred_at {window}" in raised
    assert "JOIN sensed s ON s.facility_id = q.facility_id AND s.is_drill = q.is_drill AND" in raised
    assert raised.endswith("GROUP BY q.event_id, q.facility_id")  # one row per pair: the quake branch cannot fan out


def test_sensor_raise_sits_only_in_the_quake_branchs_non_high_arm_after_the_radius_filter():
    sql = _code_flat()
    quake = _quake_branch_of_candidates()
    assert quake.count("r.event_id IS NOT NULL") == 1
    assert "LEFT JOIN raised r ON r.event_id = q.event_id AND r.facility_id = q.facility_id" in quake
    assert sql.count("sensed") == 2 and sql.count("raised") == 2  # each CTE and its one use: no other branch
    arms = (
        "WHEN q.distance_km < POWER(10, 0.5 * q.magnitude - 1.55) / 2 THEN 'HIGH' "
        "WHEN r.event_id IS NOT NULL THEN 'HIGH' ELSE 'LOW' END"
    )
    assert arms in quake
    assert quake.endswith("WHERE q.distance_km < POWER(10, 0.5 * q.magnitude - 1.55)")  # radius filter bounds the raise
    assert "LEFT JOIN ended e ON l.event_id = e.event_id WHERE l.kind = 'SENSOR'" in sql
    assert (
        "AND e.event_id IS NULL ), quake_distance AS" in sql
    )  # an ended sensor stops raising; sensed is not aggregated


def test_quake_branch_takes_source_and_is_drill_from_the_quake_row():
    flat = _quake_branch_of_candidates()
    assert "q.event_id, q.facility_id, q.kind, q.source, q.is_drill, q.distance_km" in flat
    assert "s.source" not in flat and "r.is_drill" not in flat  # the sensed side only matches, never labels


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
        for t in ("facilities", "crews", "crew_telemetry", "shelter_inventory")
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
    assert (
        "lightning_topics = merge(local.pipeline_lightning_topics, local.sitrep_lightning_topics, "
        "local.sensor_lightning_topics)" in main
    )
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


# --- Scored sensor readings (sql/29) ----------------------------------------------------------------------
SCORED_COLUMNS = (
    "facility_id",
    "ts",
    "accel_g",
    "forecast_value",
    "upper_bound",
    "by_ml",
    "by_rule",
    "source",
    "is_drill",
    "run_id",
)


def _main_tf() -> str:
    return (ROOT / "terraform" / "sound-response" / "main.tf").read_text(encoding="utf-8")


def test_scored_readings_table_is_append_only_keyed_by_facility_with_the_contract_columns():
    columns, options = _tables()["sensor_readings_scored"]
    for column in SCORED_COLUMNS:
        assert _has_column(columns, column), column
    # Append-only is what the sensor-hazards OVER needs; an upsert key would make the input a retract stream.
    assert "PRIMARY KEY" not in columns
    assert "'changelog.mode' = 'append'" in options
    # `key` carries facility_id (a raw key must be named `key`); facility_id stays a column of its own.
    assert "DISTRIBUTED BY (`key`)" in (SQL_DIR / "29-table-sensor-readings-scored.sql").read_text(encoding="utf-8")
    # The reading's own clock drives the OVER, not the Kafka record time.
    assert re.search(r"ts\s+TIMESTAMP\(3\)\s+NOT NULL", columns)
    assert re.search(r"WATERMARK FOR ts AS ts\b", columns)
    assert re.search(r"source\s+STRING\s+NOT NULL", columns) and re.search(r"is_drill\s+BOOLEAN\s+NOT NULL", columns)


def test_scoring_statement_uses_the_ml_function_with_its_starting_parameters():
    sql = _code((SQL_DIR / "29-insert-sensor-readings-scored.sql").read_text(encoding="utf-8"))
    assert "INSERT INTO sensor_readings_scored" in sql and "FROM structure_telemetry" in sql
    assert "ML_DETECT_ANOMALIES(accel_g, ts" in sql and "ROBUST" not in sql
    for name, value in (
        ("minTrainingSize", "24"),
        ("maxTrainingSize", "120"),
        ("confidencePercentage", "99.9"),
        ("enableStl", "FALSE"),
    ):
        assert f"'{name}' VALUE {value}" in sql, name
    assert "OVER (PARTITION BY `key` ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)" in sql
    # Upward only (a drop after a spike is not a hazard), NULL during warm-up becomes FALSE, rule backstop at 0.2 g.
    assert "COALESCE(r.is_anomaly AND r.actual_value > r.upper_bound, FALSE) AS by_ml" in sql
    assert "COALESCE(accel_g > 0.2, FALSE) AS by_rule" in sql
    insert_columns = _output_columns(_branches(_split_statements(sql)[0])[0])
    assert set(SCORED_COLUMNS) <= insert_columns


def test_scored_readings_wait_60_seconds_and_are_served_but_not_newest_first():
    main = _main_tf()
    assert "sensor_readings_scored" not in setup_rtce.NEWEST_FIRST
    outputs = (ROOT / "terraform" / "sound-response" / "outputs.tf").read_text(encoding="utf-8")
    assert "sensor_readings_scored" not in re.search(r'output "newest_first_topics" \{.*?\n\}', outputs, re.S).group(0)
    sensor = re.search(r"sensor_lightning_topics = var\.enable_lightning \? \{(.*?)\n  \} : \{\}", main, re.S).group(1)
    description = re.search(r'^\s+sensor_readings_scored\s+= "([^"]*)"', sensor, re.M).group(1)
    assert len(description) <= 256
    # Own Lightning resource after the table and its catalog wait; the shared `served` chain (which the dispatch
    # INSERTs wait on) never mentions it, so a failed scoring path cannot block dispatches.
    assert "sensor_readings_scored" not in re.search(r"pipeline_lightning_topics = .*?\n  \} : \{\}", main, re.S).group(
        0
    )
    own = re.search(r'resource "confluent_rtce_topic" "sensor_readings_scored" \{.*?\n\}', main, re.S).group(0)
    assert "for_each = local.sensor_lightning_topics" in own and "terraform_data.sensor_readings_scored_wait" in own
    served = re.search(r'resource "confluent_rtce_topic" "served" \{.*?\n\}', main, re.S).group(0)
    assert "sensor_readings_scored" not in served
    wait = re.search(r'resource "terraform_data" "sensor_readings_scored_wait" \{.*?\n\}', main, re.S).group(0)
    assert "confluent_flink_statement.sensor_readings_scored.id" in wait and "time.sleep(60)" in wait
    for name, statement, file in (
        ("sensor_readings_scored", "sound-table-sensor-readings-scored", "29-table-sensor-readings-scored.sql"),
        (
            "insert_sensor_readings_scored",
            "sound-insert-sensor-readings-scored",
            "29-insert-sensor-readings-scored.sql",
        ),
    ):
        block = re.search(rf'resource "confluent_flink_statement" "{name}" \{{.*?\n\}}', main, re.S).group(0)
        assert f'statement_name = "{statement}"' in block
        assert f"sql/{file}" in block
    insert = re.search(r'resource "confluent_flink_statement" "insert_sensor_readings_scored" \{.*?\n\}', main, re.S)
    assert "terraform_data.sensor_readings_scored_wait" in insert.group(0)
    assert "terraform_data.catalog_wait" in insert.group(0)  # structure_telemetry must be resolvable


def _final_select(statement: str) -> dict[str, str]:
    """Output name -> expression of a statement's last top-level SELECT list, with a message if the shape changes."""
    code = _code(statement)
    masked = _mask_nested(code)
    selects = [m.end() for m in re.finditer(r"\bSELECT\b", masked, re.I)]
    assert selects, "no top-level SELECT found; the statement's shape changed"
    from_at = re.search(r"\bFROM\b", masked[selects[-1] :], re.I)
    assert from_at, "the final SELECT has no top-level FROM; the statement's shape changed"
    start, end = selects[-1], selects[-1] + from_at.start()
    items = {}
    for lo, hi in _comma_spans(masked, start, end):
        text = " ".join(code[lo:hi].split())
        name = re.search(r"`?(\w+)`?$", text)
        assert name, f"cannot read an output name from select item {text!r}"
        expression = re.sub(r"\s+AS\s+`?\w+`?$", "", text) if re.search(r"\sAS\s+`?\w+`?$", text) else text
        items[name.group(1)] = expression
    return items


def _comma_spans(masked: str, start: int, end: int) -> list[tuple[int, int]]:
    cuts = [start - 1, *[i for i in range(start, end) if masked[i] == ","], end]
    spans = [(cuts[i] + 1, cuts[i + 1]) for i in range(len(cuts) - 1)]
    return [(lo, hi) for lo, hi in spans if masked[lo:hi].strip()]


def test_scoring_statement_passes_the_telemetry_columns_through_unchanged():
    sql = (SQL_DIR / "29-insert-sensor-readings-scored.sql").read_text(encoding="utf-8")
    # DRILL invariant: source, is_drill and run_id are the reading's own, never a literal.
    assert re.search(
        r"SELECT\s+`key` AS facility_id,\s+ts,\s+accel_g,\s+source,\s+is_drill,\s+run_id,\s+ML_DETECT", _code(sql)
    )
    items = _final_select(sql)
    for column in ("facility_id", "ts", "accel_g", "source", "is_drill", "run_id"):
        assert items[column] == column, f"{column} must be selected unchanged, got {items[column]!r}"


def test_no_resource_outside_the_sensor_path_references_a_sensor_resource():
    # The anomaly model is optional to the core drill: nothing the core chain or dispatch/sitrep path deploys may wait
    # on a sensor statement, wait or Lightning Table, so a failed model statement cannot block them.
    blocks = re.findall(r'^resource "\w+" "(\w+)" \{.*?^\}', _main_tf(), re.S | re.M)
    names = re.findall(r'^resource "\w+" "(\w+)" \{', _main_tf(), re.M)
    assert len(blocks) == len(names) > 20
    for match in re.finditer(r'^resource "\w+" "(\w+)" \{.*?^\}', _main_tf(), re.S | re.M):
        if "sensor" not in match.group(1):
            assert "sensor" not in match.group(0), f"{match.group(1)} references a sensor resource"


def test_scoring_statement_sets_an_explicit_idle_timeout():
    main = _main_tf()
    # Documented property (docs.confluent.io/cloud/current/flink/reference/statements/set.html), default 0 ms = off;
    # statements ignore later property changes, so it must be set at creation.
    props = re.search(
        r"sensor_sql_props = merge\(local\.sql_props, \{ \"sql\.tables\.scan\.idle-timeout\" = \"10 s\" \}\)", main
    )
    assert props
    block = re.search(
        r'resource "confluent_flink_statement" "insert_sensor_readings_scored" \{.*?\n\}', main, re.S
    ).group(0)
    assert "properties     = local.sensor_sql_props" in block


# --- Sensor hazards (sql/29) ------------------------------------------------------------------------------
def _sensor_hazards() -> str:
    return (SQL_DIR / "29-insert-sensor-hazards.sql").read_text(encoding="utf-8")


def test_sensor_hazard_statement_is_named_and_reads_uncommitted_with_an_idle_timeout():
    main = _main_tf()
    block = re.search(r'resource "confluent_flink_statement" "insert_sensor_hazards" \{.*?\n\}', main, re.S).group(0)
    assert 'statement_name = "sound-insert-sensor-hazards"' in block and "sql/29-insert-sensor-hazards.sql" in block
    for dependency in (
        "confluent_flink_statement.source",
        "confluent_flink_statement.hazard_events_from_raw",
        "terraform_data.sensor_readings_scored_wait",
        "confluent_flink_statement.insert_sensor_readings_scored",
    ):
        assert dependency in block, dependency
    # The scored table has four buckets and few keys, so idle partitions must not hold its watermark back.
    assert "properties     = local.sensor_sql_props" in block
    code = _code(_sensor_hazards())
    assert "FROM sensor_readings_scored /*+ OPTIONS('kafka.consumer.isolation-level' = 'read-uncommitted') */" in code


def test_sensor_hazard_rows_follow_the_hazard_events_contract():
    code = _code(_sensor_hazards())
    # Flagged = model upward anomaly or rule; START = the only flag in a two-minute range that includes the current row.
    assert "COALESCE(by_ml, FALSE) OR COALESCE(by_rule, FALSE) AS is_flag" in code
    assert "OVER (PARTITION BY facility_id, run_id ORDER BY ts RANGE BETWEEN INTERVAL '2' MINUTE PRECEDING" in code
    assert len(re.findall(r"\bOVER\b", code)) == 1
    assert "WHERE is_flag AND recent = 1" in code
    items = _final_select(_sensor_hazards())
    assert items["kind"] == "CAST('SENSOR' AS STRING)" and items["severity"] == "CAST('Moderate' AS STRING)"
    assert items["expires_at"] == "ts + INTERVAL '15' MINUTE"
    for column in ("lat", "lon", "magnitude", "depth_km"):
        assert items[column] == "CAST(NULL AS DOUBLE)", column
    assert items["nws_zones"] == "CAST(NULL AS ARRAY<STRING>)"
    for rejected in ("CURRENT_TIMESTAMP", "ARRAY[]", "LATERAL", "TO_CHANGELOG", " LAG("):
        assert rejected not in code, rejected


def test_sensor_hazard_carries_the_drill_columns_unchanged():
    # DRILL invariant: a literal such as 'REAL' AS source or FALSE AS is_drill would compile and hide a drill.
    items = _final_select(_sensor_hazards())
    for column, expression in (("source", "source"), ("is_drill", "is_drill"), ("occurred_at", "ts")):
        assert items[column] == expression, f"{column} must be {expression!r}, got {items[column]!r}"
    code = _code(_sensor_hazards())
    assert re.search(r"is_drill,\s+run_id\s+FROM sensor_readings_scored", code), (
        "flagged must pass the reading's columns"
    )
    assert re.search(r"source,\s+is_drill,\s+run_id,\s+SUM\(", code), "windowed must pass the reading's columns"


def test_sensor_hazard_headline_has_exactly_the_two_documented_forms():
    code = _code(_sensor_hazards())
    headline = " ".join(_final_select(_sensor_hazards())["headline"].split())
    assert headline.startswith("CONCAT( CASE WHEN is_drill THEN 'DRILL: ' ELSE '' END, 'Bridge sensor anomaly: ', ")
    assert "CAST(CAST(accel_g AS DECIMAL(10, 2)) AS STRING)" in headline
    # Rule-flagged: the alarm level, never the model's bound (and so never labelled model).
    assert "WHEN by_rule THEN ' g, above the 0.20 g alarm level'" in headline
    # Model-only: the bound, two decimals, labelled model.
    assert (
        "ELSE CONCAT(' g, above its normal band of under ', CAST(CAST(upper_bound AS DECIMAL(10, 2)) AS STRING), "
        "' g (model)')" in headline
    )
    assert "alarm level" not in headline.split("ELSE CONCAT")[1] and "COALESCE" not in headline
    assert code.count("DECIMAL(10, 2)") == 2


def test_sensor_hazard_header_records_the_why():
    lines = _sensor_hazards().splitlines()
    header = " ".join(line.removeprefix("--").strip() for line in lines if line.startswith("--")).lower()
    for phrase in ("nothing here predicts", "upward only", "no other flag", "never presented as detected by the model"):
        assert phrase in header, phrase
    assert "drill writes those expired rows" in header
    # The header must claim no more than the row's contract.
    assert "reaches facility_exposure" not in header and "31 maps" not in header


def test_sensor_hazard_select_matches_the_hazard_events_column_list():
    # An INSERT without a column list is positional: the SELECT must name the DDL's columns in the DDL's order.
    ddl = re.findall(r"^\s*`?(\w+)`?\s+\w", _tables()["hazard_events"][0], re.M)
    assert ddl[-1] == "facility_id", "hazard_events must declare facility_id last"
    selected = list(_final_select(_sensor_hazards()))
    assert selected == ddl, f"SELECT {selected} does not match hazard_events {ddl}"


def test_sensor_hazard_id_expression_is_the_drills_id():
    # The drill's EXPIRED rows end exactly these ids: scripts.drill.sensor_event_id builds the drill form.
    drill_id = sensor_event_id("RUN", "F-1")
    prefix, rest = drill_id.split("RUN")
    assert rest == "-F-1", "id must be <prefix><run_id>-<facility_id>"
    real_prefix = prefix.removeprefix("DRILL-")
    assert real_prefix == "SENSOR-"
    expected = f"CASE WHEN is_drill THEN '{prefix}' ELSE '{real_prefix}' END || run_id || '-' || facility_id"
    assert _final_select(_sensor_hazards())["key"] == f"COALESCE({expected}, '')"


# The detail column: the raising sensor's headline, carried from 31 to the agent's task in 44.


def test_detail_is_a_nullable_string_on_every_hop_and_the_inserts_carry_it():
    for name in ("facility_exposure", "impacted_facilities", "dispatch_candidates", "dispatch_requests"):
        assert re.search(r"^\s*detail STRING,?\s*$", _tables()[name][0], re.M), f"{name} needs a nullable detail"
    assert re.search(r"^\s*top_detail STRING,", _tables()["facility_state"][0], re.M)
    flat = lambda name: " ".join(_code((SQL_DIR / name).read_text(encoding="utf-8")).split())  # noqa: E731
    assert flat("31-facility-exposure.sql").endswith(
        "c.expires_at, c.detail FROM candidates c LEFT JOIN ended e ON c.event_id = e.event_id;"
    )
    assert "NULLIF(SPLIT_INDEX(w.top, '|', 4), '') AS top_detail" in flat("32-facility-state.sql")
    assert "MAX(top_detail) AS detail FROM TO_CHANGELOG" in flat("43-insert-impacted-facilities.sql")
    assert "r.candidates, r.candidate_count, i.detail FROM impacted_facilities" in flat(
        "43-insert-dispatch-candidates.sql"
    )
    assert "candidates, candidate_count, detail FROM TO_CHANGELOG" in flat("43-insert-dispatch-requests.sql")
    assert "candidates, detail FROM dispatch_requests" in flat("44-insert-dispatches.sql")


def test_facility_state_packs_detail_as_the_fifth_field_of_the_top_exposure():
    flat = _code((SQL_DIR / "32-facility-state.sql").read_text(encoding="utf-8"))
    flat = " ".join(flat.split())
    tail = "event_id, COALESCE(kind, ''), source, COALESCE(detail, ''))"
    # A HIGH carrying a detail outranks a plain HIGH, or a weather HIGH with a higher-sorting id would win the MAX,
    # top_detail would be NULL and the card would freeze without the reading.
    assert f"WHEN 'HIGH' THEN CONCAT_WS('|', CASE WHEN detail IS NOT NULL THEN '3' ELSE '2' END, {tail}" in flat
    assert f"WHEN 'LOW' THEN CONCAT_WS('|', '1', {tail}" in flat
    assert "SPLIT_INDEX(w.top, '|', 0) IN ('2', '3') THEN 'HIGH'" in flat
    assert "SPLIT_INDEX(w.top, '|', 0) = '1' AND f.criticality = 1 THEN 'HIGH'" in flat
    # String order, as MAX compares: the raised pair beats a competing HIGH whose event id sorts higher.
    raised = "|".join(("3", "DRILL-QUAKE-1", "QUAKE", "SIMULATED", "Bridge sensor anomaly"))
    weather = "|".join(("2", "urn:oid:zzz", "WEATHER_ALERT", "SIMULATED", ""))
    assert max(raised, weather) == raised


def test_only_the_sensor_raised_quake_arm_sets_detail():
    quake = _quake_branch_of_candidates()
    assert (
        "CASE WHEN q.distance_km < POWER(10, 0.5 * q.magnitude - 1.55) / 2 THEN CAST(NULL AS STRING) "
        "ELSE r.detail END AS detail"
    ) in quake
    code = _code((SQL_DIR / "31-facility-exposure.sql").read_text(encoding="utf-8"))
    branches = _branches(re.search(r"\bcandidates AS \((.*)\)\s*SELECT\s+CONCAT", code, re.S).group(1))
    other = " ".join(" ".join(branches[1:]).split())
    assert other.count("CAST(NULL AS STRING) AS detail") == 2  # weather and SENSOR branches
    assert "r.detail" not in other
    raised = re.search(r"raised AS \((.*?)\), candidates AS", _code_flat()).group(1)
    assert raised.strip().startswith("SELECT q.event_id, q.facility_id, MIN(s.headline) AS detail")


def test_dispatch_task_quotes_the_sensor_reading_only_when_there_is_one():
    sql = " ".join(_code((SQL_DIR / "44-insert-dispatches.sql").read_text(encoding="utf-8")).split())
    literal = (
        "CASE WHEN f.detail IS NOT NULL THEN CONCAT('; sensor=', f.detail, "
        "'. WHY is one short sentence for a recommended post-earthquake inspection of this bridge: "
        "quote the reading in g against the normal band for that bridge, "
        "or against the 0.20 g alarm level when the fixed rule fired') ELSE '' END"
    )
    assert literal in sql
    assert "'; is_drill=', CASE WHEN f.is_drill THEN 'true' ELSE 'false' END" in sql
    # No forecasting or detection claim, and the agent is never credited with confirming the reading.
    task = sql.lower().split("lateral table(ai_run_agent(")[1].split("'dispatch_agent_log'")[0]
    for phrase in ("predict", "early warning", "before the earthquake", "dispatched", "confirm", "detected"):
        assert phrase not in task, phrase
